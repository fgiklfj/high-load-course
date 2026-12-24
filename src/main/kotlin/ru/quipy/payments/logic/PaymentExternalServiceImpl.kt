package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import org.springframework.http.HttpStatus
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.PriorityQueue
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.ScheduledFuture
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger

class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentEvents: PaymentEventRecorder,
    private val paymentProviderHostPort: String,
    private val token: String,
    private val meterRegistry: MeterRegistry,
    private val runtime: PaymentExecutionRuntime,
) : PaymentExternalSystemAdapter, AutoCloseable {
    companion object {
        private val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapterImpl::class.java)
        private val mapper = ObjectMapper().registerKotlinModule()
        const val DEADLINE_MARGIN_MILLIS = 150L
        const val RETRY_DELAY_MILLIS = 200L
        const val MAX_PAYMENT_ATTEMPTS = 2
        const val TEMPORARY_ERROR_MESSAGE = "Temporary error"
    }

    private data class AttemptResult(val success: Boolean, val message: String?, val status: Int? = null)

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests
    private val limiter = AsyncRequestLimiter(
        rateLimitPerSec, parallelRequests,
        maxOf(parallelRequests, rateLimitPerSec * 60),
        runtime.scheduler,
    )
    private val activeCalls = ConcurrentHashMap.newKeySet<CompletableFuture<HttpResponse<String>>>()
    private val closed = AtomicBoolean()
    private val throughputPerMillis = minOf(
        parallelRequests.toDouble() / requestAverageProcessingTime.toMillis(),
        rateLimitPerSec / 1000.0,
    )
    private val inFlight = AtomicInteger()
    private val processing = AtomicInteger()

    private val outgoingCounter = Counter.builder("payments.outgoing")
        .description("Requests sent to the external payment system")
        .tag("account", accountName)
        .register(meterRegistry)

    private val retryCounter = Counter.builder("payments.retries")
        .description("Repeated requests sent to the external payment system")
        .tag("account", accountName)
        .register(meterRegistry)

    private val providerLatency = Timer.builder("payments.provider.duration")
        .description("Duration of individual HTTP attempts to the payment provider")
        .tag("account", accountName)
        .publishPercentileHistogram()
        .register(meterRegistry)

    init {
        Gauge.builder("payments.queue.size", inFlight) { it.get().toDouble() }
            .description("Accepted payments that are not completed yet")
            .tag("account", accountName)
            .register(meterRegistry)
        Gauge.builder("payments.account.capacity") { throughputPerMillis * 1000 }
            .description("Theoretical account throughput, requests per second")
            .tag("account", accountName)
            .register(meterRegistry)
    }

    private fun completed(result: String) {
        Counter.builder("payments.completed")
            .tag("account", accountName)
            .tag("result", result)
            .register(meterRegistry)
            .increment()
    }


    init { runtime.manage(this) }

    override fun tryReserve(deadline: Long): Long {
        if (closed.get()) return 1000L
        while (true) {
            val current = inFlight.get()
            val waiting = (current - processing.get()).coerceAtLeast(0)
            val expectedDuration = waiting / throughputPerMillis +
                requestAverageProcessingTime.toMillis() + DEADLINE_MARGIN_MILLIS
            if (now() + expectedDuration.toLong() > deadline) return 1000L
            if (inFlight.compareAndSet(current, current + 1)) return 0L
        }
    }

    override fun release() { inFlight.decrementAndGet() }

    override fun performPaymentAsync(
        paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long,
    ): CompletableFuture<Unit> {
        val transactionId = UUID.randomUUID()
        val result = CompletableFuture<Unit>()
        val operation = try {
            runtime.database {
                paymentEvents.submitted(
                    paymentId, transactionId, now(),
                    Duration.ofMillis((now() - paymentStartedAt).coerceAtLeast(0)),
                )
            }.thenCompose {
                performAttempt(paymentId, transactionId, amount, deadline, 1)
            }.thenCompose { outcome ->
                runtime.database {
                    paymentEvents.processed(paymentId, transactionId, outcome.success, outcome.message)
                    completed(
                        if (outcome.success) "success"
                        else if (outcome.status == null && outcome.message?.startsWith("Deadline") == true) "deadline_exceeded"
                        else "failure"
                    )
                    Unit
                }
            }
        } catch (e: Exception) {
            CompletableFuture.failedFuture<Unit>(e)
        }
        operation.whenComplete { _, error ->
            release()
            if (error == null) result.complete(Unit)
            else {
                completed("error")
                result.completeExceptionally(unwrap(error))
            }
        }
        return result
    }

    private fun performAttempt(
        paymentId: UUID, transactionId: UUID, amount: Int, deadline: Long, attempt: Int,
    ): CompletableFuture<AttemptResult> {
        val providerDeadline = deadline - DEADLINE_MARGIN_MILLIS
        return limiter.acquire(providerDeadline).thenCompose { permit ->
            val call = try {
                sendAttempt(paymentId, transactionId, amount, providerDeadline, attempt)
            } catch (e: Exception) {
                CompletableFuture.failedFuture<AttemptResult>(e)
            }
            call.whenComplete { _, _ -> permit.close() }
        }.handle { outcome, error ->
            if (error == null) outcome
            else AttemptResult(false, unwrap(error).let {
                if (it is TimeoutException) "Deadline exceeded while waiting for provider limits"
                else "${it.javaClass.simpleName}: ${it.message}"
            })
        }.thenCompose { outcome ->
            val retryable = outcome.status != null && (
                outcome.message == TEMPORARY_ERROR_MESSAGE ||
                    (outcome.status == HttpStatus.REQUEST_TIMEOUT.value() && outcome.message == "Timeout")
                )
            if (retryable && attempt < MAX_PAYMENT_ATTEMPTS &&
                providerDeadline - now() > RETRY_DELAY_MILLIS + requestAverageProcessingTime.toMillis()
            ) {
                runtime.delay(RETRY_DELAY_MILLIS).thenCompose {
                    performAttempt(paymentId, transactionId, amount, deadline, attempt + 1)
                }
            } else {
                CompletableFuture.completedFuture(outcome)
            }
        }
    }

    private fun sendAttempt(
        paymentId: UUID, transactionId: UUID, amount: Int, providerDeadline: Long, attempt: Int,
    ): CompletableFuture<AttemptResult> {
        if (closed.get()) return CompletableFuture.failedFuture(RejectedExecutionException("Payment adapter stopped"))
        val remaining = providerDeadline - now()
        if (remaining <= 0) return CompletableFuture.failedFuture(TimeoutException("Provider deadline exceeded"))
        val timeoutMillis = minOf(remaining, requestAverageProcessingTime.toMillis() * 2)
        val params = linkedMapOf(
            "serviceName" to serviceName, "token" to token, "accountName" to accountName,
            "transactionId" to transactionId.toString(), "paymentId" to paymentId.toString(),
            "amount" to amount.toString(), "timeout" to Duration.ofMillis(timeoutMillis).toString(),
        ).entries.joinToString("&") { (name, value) ->
            "$name=${URLEncoder.encode(value, StandardCharsets.UTF_8)}"
        }
        val request = HttpRequest.newBuilder()
            .uri(URI.create("http://$paymentProviderHostPort/external/process?$params"))
            .timeout(Duration.ofMillis(timeoutMillis + DEADLINE_MARGIN_MILLIS))
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()
        outgoingCounter.increment()
        if (attempt > 1) retryCounter.increment()
        processing.incrementAndGet()
        val startedAt = System.nanoTime()
        val response = try {
            runtime.client.sendAsync(request, HttpResponse.BodyHandlers.ofString())
        } catch (e: Exception) {
            processing.decrementAndGet()
            providerLatency.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
            return CompletableFuture.failedFuture(e)
        }
        activeCalls += response
        if (closed.get()) response.cancel(true)
        return response.handle { received, error ->
            try {
                if (error != null) {
                    val cause = unwrap(error)
                    logger.warn("[{}] HTTP attempt failed for payment {}: {}", accountName, paymentId, cause.toString())
                    AttemptResult(false, "${cause.javaClass.simpleName}: ${cause.message}")
                } else {
                    val body = mapper.readValue(received.body(), ExternalSysResponse::class.java)
                    AttemptResult(body.result, body.message, received.statusCode())
                }
            } finally {
                activeCalls -= response
                processing.decrementAndGet()
                providerLatency.record(System.nanoTime() - startedAt, TimeUnit.NANOSECONDS)
            }
        }
    }

    private fun unwrap(error: Throwable): Throwable =
        if (error is CompletionException && error.cause != null) unwrap(error.cause!!) else error

    override fun close() {
        if (closed.compareAndSet(false, true)) {
            limiter.close()
            activeCalls.forEach { it.cancel(true) }
        }
    }

    override fun price() = properties.price
    override fun isEnabled() = properties.enabled
    override fun name() = accountName
}

fun now() = System.currentTimeMillis()

class AsyncRequestLimiter(
    ratePerSecond: Int,
    private val parallelRequests: Int,
    private val maxPending: Int,
    private val scheduler: ScheduledExecutorService,
) : AutoCloseable {
    private data class Waiting(val deadline: Long, val sequence: Long, val future: CompletableFuture<Permit>)

    class Permit internal constructor(private val release: () -> Unit) : AutoCloseable {
        private val released = AtomicBoolean()
        override fun close() {
            if (released.compareAndSet(false, true)) release()
        }
    }

    init { require(ratePerSecond > 0 && parallelRequests > 0 && maxPending > 0) }

    private val intervalNanos = (1_000_000_000L + ratePerSecond - 1) / ratePerSecond
    private val lock = Any()
    private val waiting = PriorityQueue(compareBy<Waiting> { it.deadline }.thenBy { it.sequence })
    private var sequence = 0L
    private val permits = Semaphore(parallelRequests, true)
    private var nextStartNanos = System.nanoTime()
    private var wakeup: ScheduledFuture<*>? = null
    private var closed = false

    fun acquire(deadline: Long): CompletableFuture<Permit> {
        val result = CompletableFuture<Permit>()
        synchronized(lock) {
            when {
                closed -> result.completeExceptionally(RejectedExecutionException("Payment limiter is closed"))
                deadline <= System.currentTimeMillis() -> result.completeExceptionally(TimeoutException("Deadline exceeded before sending"))
                waiting.size >= maxPending -> result.completeExceptionally(RejectedExecutionException("Payment send queue is full"))
                else -> {
                    waiting.add(Waiting(deadline, sequence++, result))
                    schedule(0)
                }
            }
        }
        return result
    }

    private fun schedule(delayNanos: Long) {
        wakeup?.cancel(false)
        wakeup = scheduler.schedule(::dispatch, delayNanos.coerceAtLeast(0), TimeUnit.NANOSECONDS)
    }

    private fun dispatch() {
        val expired = mutableListOf<CompletableFuture<Permit>>()
        var granted: Pair<CompletableFuture<Permit>, Permit>? = null
        synchronized(lock) {
            wakeup = null
            if (closed) return
            val now = System.currentTimeMillis()
            while (waiting.isNotEmpty() && (waiting.peek().future.isDone || waiting.peek().deadline <= now)) {
                val item = waiting.remove()
                if (!item.future.isDone) expired += item.future
            }
            val nanoTime = System.nanoTime()
            if (waiting.isNotEmpty() && nanoTime - nextStartNanos >= 0 && permits.tryAcquire()) {
                val item = waiting.remove()
                nextStartNanos = nanoTime + intervalNanos
                granted = item.future to Permit {
                    synchronized(lock) {
                        permits.release()
                        if (!closed && waiting.isNotEmpty()) schedule(0)
                    }
                }
            }
            if (waiting.isNotEmpty()) {
                val untilDeadline = TimeUnit.MILLISECONDS.toNanos((waiting.peek().deadline - now).coerceAtLeast(0))
                val delay = if (permits.availablePermits() == 0) untilDeadline
                    else minOf(untilDeadline, (nextStartNanos - System.nanoTime()).coerceAtLeast(0))
                schedule(delay)
            }
        }
        expired.forEach { it.completeExceptionally(TimeoutException("Deadline exceeded while waiting for provider limits")) }
        granted?.let { (future, permit) -> if (!future.complete(permit)) permit.close() }
    }

    override fun close() {
        val pending = synchronized(lock) {
            closed = true
            wakeup?.cancel(false)
            waiting.map { it.future }.also { waiting.clear() }
        }
        pending.forEach { it.completeExceptionally(RejectedExecutionException("Payment limiter is closed")) }
    }
}
