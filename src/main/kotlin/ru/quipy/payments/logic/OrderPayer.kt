package ru.quipy.payments.logic

import io.micrometer.core.instrument.Metrics
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.stereotype.Service
import ru.quipy.common.utils.ExecutorTask
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.util.*
import java.util.concurrent.ScheduledThreadPoolExecutor
import java.util.concurrent.TimeUnit

@Service
class OrderPayer {

    companion object {
        val logger: Logger = LoggerFactory.getLogger(OrderPayer::class.java)
    }

    @Autowired
    private lateinit var paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>

    @Autowired
    private lateinit var paymentService: PaymentService

    // Каждая принятая оплата ставится в очередь на свой момент отправки (см. processPayment).
    // Очередь планировщика упорядочена по этому моменту; её длину ограничивает входной лимитер по дедлайну
    private val paymentExecutor by lazy {
        ScheduledThreadPoolExecutor(paymentService.parallelism(), NamedThreadFactory("payment-submission-executor")).also { executor ->
            Metrics.gauge("shop_payment_queue_size", executor) { it.queue.size.toDouble() }
            // Сколько потоков пула сейчас заняты оплатами и сколько их всего: видно, хватает ли потоков (закон Литтла)
            Metrics.gauge("shop_payment_executor_active_threads", executor) { it.activeCount.toDouble() }
            Metrics.gauge("shop_payment_executor_pool_size", executor) { it.corePoolSize.toDouble() }
        }
    }

    private val acceptedPayments = Metrics.counter("shop_payment_requests", "result", "accepted")
    private val rejectedPayments = Metrics.counter("shop_payment_requests", "result", "rejected")

    fun processPayment(orderId: UUID, amount: Int, paymentId: UUID, deadline: Long): Long {
        // Не берём оплату, которую не успеем провести до дедлайна: просим клиента прийти позже, вместо того чтобы платить провайдеру за опоздавший запрос
        val sendAt = paymentService.reserveSendSlot(deadline) ?: reject(deadline)

        val createdAt = System.currentTimeMillis()
        // Исключение внутри задачи планировщик молча сохранил бы в никем не читаемый Future, поэтому ExecutorTask логирует его сам
        paymentExecutor.schedule(ExecutorTask("payment $paymentId for order $orderId") {
            val createdEvent = paymentESService.create {
                it.create(
                    paymentId,
                    orderId,
                    amount
                )
            }
            logger.trace("Payment ${createdEvent.paymentId} for order $orderId created.")

            paymentService.submitPaymentRequest(paymentId, amount, createdAt, deadline)
        }, sendAt - createdAt, TimeUnit.MILLISECONDS)
        acceptedPayments.increment()
        return createdAt
    }

    private fun reject(deadline: Long): Nothing {
        rejectedPayments.increment()
        throw PaymentRejectedException(paymentService.retryAfter(deadline))
    }
}

class PaymentRejectedException(val retryAfter: Long) : RuntimeException("Payment can't be processed before the deadline")