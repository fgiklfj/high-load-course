package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import java.net.http.HttpClient
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.RejectedExecutionException
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.ThreadPoolExecutor
import java.util.concurrent.TimeUnit
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate

@Service
class OrderPayer(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentService: PaymentService,
    private val runtime: PaymentExecutionRuntime,
) {
    companion object {
        private val logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        val createdAt = now()
        val creation = try {
            runtime.database {
                paymentESService.create { it.create(paymentId, orderId, amount) }
                Unit
            }
        } catch (e: RejectedExecutionException) {
            paymentService.releaseReservation()
            throw TooManyRequestsException(1000)
        }
        creation.whenComplete { _, error ->
            if (error != null) paymentService.releaseReservation()
        }
        creation.thenCompose {
            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }.whenComplete { _, error ->
            if (error != null) logger.error("Asynchronous payment failed: {}", paymentId, error)
        }
        return createdAt
    }
}

@Component
class PaymentExecutionRuntime(
    @Value("\${payment.async.database-threads:32}") databaseThreads: Int,
    @Value("\${payment.async.database-queue-capacity:20000}") databaseQueueCapacity: Int,
) : AutoCloseable {
    private val databaseExecutor = ThreadPoolExecutor(
        databaseThreads, databaseThreads, 0, TimeUnit.MILLISECONDS,
        LinkedBlockingQueue(databaseQueueCapacity), NamedThreadFactory("payment-database"),
        ThreadPoolExecutor.AbortPolicy(),
    )
    private val networkExecutor = Executors.newFixedThreadPool(8, NamedThreadFactory("payment-http"))
    val scheduler = ScheduledThreadPoolExecutor(1, NamedThreadFactory("payment-scheduler")).apply {
        removeOnCancelPolicy = true
    }
    val client: HttpClient = HttpClient.newBuilder()
        .connectTimeout(Duration.ofSeconds(5))
        .executor(networkExecutor)
        .build()
    private val resources = CopyOnWriteArrayList<AutoCloseable>()
    private val delays = ConcurrentHashMap.newKeySet<CompletableFuture<Unit>>()

    fun manage(resource: AutoCloseable) { resources += resource }

    fun <T> database(action: () -> T): CompletableFuture<T> =
        CompletableFuture.supplyAsync(action, databaseExecutor)

    fun delay(millis: Long): CompletableFuture<Unit> {
        val future = CompletableFuture<Unit>()
        delays += future
        try {
            val task = scheduler.schedule({ future.complete(Unit) }, millis, TimeUnit.MILLISECONDS)
            future.whenComplete { _, _ -> task.cancel(false); delays -= future }
        } catch (e: RejectedExecutionException) {
            delays -= future
            future.completeExceptionally(e)
        }
        return future
    }

    @PreDestroy
    override fun close() {
        resources.forEach(AutoCloseable::close)
        delays.forEach { it.completeExceptionally(RejectedExecutionException("Payment runtime stopped")) }
        scheduler.shutdownNow()
        networkExecutor.shutdownNow()
        databaseExecutor.shutdown()
    }
}

interface PaymentEventRecorder {
    fun submitted(paymentId: UUID, transactionId: UUID, startedAt: Long, queuedFor: Duration)
    fun processed(paymentId: UUID, transactionId: UUID, success: Boolean, reason: String?)
}

@Service
class EventSourcedPaymentEventRecorder(
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
) : PaymentEventRecorder {
    override fun submitted(paymentId: UUID, transactionId: UUID, startedAt: Long, queuedFor: Duration) {
        paymentESService.update(paymentId) { it.logSubmission(true, transactionId, startedAt, queuedFor) }
    }

    override fun processed(paymentId: UUID, transactionId: UUID, success: Boolean, reason: String?) {
        paymentESService.update(paymentId) { it.logProcessing(success, now(), transactionId, reason) }
    }
}
