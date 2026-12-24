package ru.quipy.payments.logic

import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import java.util.*
import java.util.concurrent.CompletableFuture


@Service
class PaymentSystemImpl(
    private val paymentAccounts: List<PaymentExternalSystemAdapter>
) : PaymentService {
    companion object {
        val logger = LoggerFactory.getLogger(PaymentSystemImpl::class.java)
    }

    override fun submitPaymentRequest(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long): CompletableFuture<Unit> {
        val completions = paymentAccounts.map { account ->
            try {
                account.performPaymentAsync(paymentId, amount, paymentStartedAt, deadline)
            } catch (e: Exception) {
                account.release()
                CompletableFuture.failedFuture<Unit>(e)
            }
        }
        return CompletableFuture.allOf(*completions.toTypedArray()).thenApply { Unit }
    }

    override fun releaseReservation() {
        paymentAccounts.forEach { it.release() }
    }

    override fun reserve(deadline: Long) {
        val reserved = mutableListOf<PaymentExternalSystemAdapter>()
        for (account in paymentAccounts) {
            val retryAfter = account.tryReserve(deadline)
            if (retryAfter > 0) {
                reserved.forEach { it.release() }
                throw TooManyRequestsException(retryAfter)
            }
            reserved += account
        }
    }
}
