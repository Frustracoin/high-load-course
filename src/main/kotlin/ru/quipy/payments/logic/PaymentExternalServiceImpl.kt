package ru.quipy.payments.logic

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import org.slf4j.LoggerFactory
import ru.quipy.common.utils.ExecutorTask
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.common.utils.SlidingWindowRateLimiter
import ru.quipy.common.utils.SlidingWindowReservations
import ru.quipy.core.EventSourcingService
import ru.quipy.payments.api.PaymentAggregate
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.*
import java.util.concurrent.Executors
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit


// Advice: always treat time as a Duration
class PaymentExternalSystemAdapterImpl(
    private val properties: PaymentAccountProperties,
    private val paymentESService: EventSourcingService<UUID, PaymentAggregate, PaymentAggregateState>,
    private val paymentProviderHostPort: String,
    private val token: String,
    // Сколько соединений с базой: потоки, которые пишут оплаты в базу, больше этого числа одновременно не работают
    private val dbConnections: Int,
) : PaymentExternalSystemAdapter {

    companion object {
        val logger = LoggerFactory.getLogger(PaymentExternalSystemAdapter::class.java)

        val mapper = ObjectMapper().registerKotlinModule()
    }

    private val serviceName = properties.serviceName
    private val accountName = properties.accountName
    private val requestAverageProcessingTime = properties.averageProcessingTime
    private val rateLimitPerSec = properties.rateLimitPerSec
    private val parallelRequests = properties.parallelRequests

    // Асинхронный http-клиент из JDK: ответов не ждёт ни один поток (неблокирующий ввод-вывод).
    // HTTP/2 - все вызовы мультиплексируются в несколько TCP-соединений вместо соединения на каждый вызов (у HTTP/1.1 - HOL blocking).
    // POST при обрыве соединения сам не повторяет - повторы делаем мы, с учётом лимитов и дедлайна
    private val client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_2).build()

    // Ответы провайдера обрабатываем в своём пуле, а не в общем ForkJoinPool, куда их по умолчанию отдаёт HttpClient:
    // обработчик пишет результат в базу (блокирующая операция), поэтому потоков столько же, сколько соединений с ней
    private val responseExecutor = Executors.newFixedThreadPool(dbConnections, NamedThreadFactory("provider-response-$accountName"))

    // Лимит провайдера - rateLimitPerSec за секунду, используем его полностью
    private val rateLimitWindow = Duration.ofSeconds(1)
    // Провайдер считает окно по моменту прихода запроса, а наш лимитер - по моменту tick перед отправкой.
    // При окне ровно rateLimitWindow запрос, ушедший сразу после освобождения слота, из-за разброса задержек
    // может прийти к провайдеру раньше, чем самый старый выпал из его окна (c7-v4: 1 rate_limit_breached на первой попытке).
    // Расписание sendSchedule уже держит запас POLL_INTERVAL, но повторы после таймаутов идут мимо него, только через
    // этот лимитер, поэтому тот же запас нужен и здесь. Цена - ~1% пропускной способности (rateLimitPerSec за 1.01 с).
    private val rateLimiter = SlidingWindowRateLimiter(rateLimitPerSec.toLong(), rateLimitWindow + SlidingWindowRateLimiter.POLL_INTERVAL)

    // Не больше parallelRequests запросов одновременно в полёте; fair - чтобы ожидающие шли по FIFO и ранние оплаты не опоздали к дедлайну
    private val parallelLimiter = Semaphore(parallelRequests, true).also { limiter ->
        // Потоки пула внутри вызова: in flight - заняли место в окне провайдера, waiting - ждут его на семафоре
        Metrics.gauge("shop_provider_in_flight", listOf(Tag.of("account", accountName)), limiter) { (parallelRequests - it.availablePermits()).toDouble() }
        Metrics.gauge("shop_provider_waiting_for_slot", listOf(Tag.of("account", accountName)), limiter) { it.queueLength.toDouble() }
    }

    private val providerRequests = Metrics.counter("shop_provider_requests", "account", accountName)

    private val retries = Metrics.counter("shop_payment_retries", "account", accountName)

    // Длительность одного вызова провайдера, отдельно для успешных и неуспешных (включая оборванные по таймауту) - для Grafana.
    // По квантилям успешных на этом графике и подобран тайм-аут попытки (attemptTimeout ниже)
    private fun providerLatency(outcome: String) = Timer.builder("shop_provider_request_duration")
        .tag("account", accountName)
        .tag("outcome", outcome)
        .publishPercentiles(0.5, 0.8, 0.9, 0.95, 0.99)
        .publishPercentileHistogram()
        .register(Metrics.globalRegistry)
    private val successLatency = providerLatency("success")
    private val failureLatency = providerLatency("failure")

    // Худшее время ответа: провайдер обещает среднее averageProcessingTime, ответ разбросан от нуля - значит, не дольше 2 * avg.
    // Это же тайм-аут попытки по умолчанию, если для аккаунта он не задан: дольше ждать нечего
    private val worstProcessingTime = requestAverageProcessingTime.multipliedBy(2)

    // Тайм-аут одной попытки, как советует курс: подбираем вручную для каждого аккаунта и задаём свойством
    // payment.attempt-timeout.<account> в application.properties. Значение берём по квантилям успешных ответов
    // (shop_provider_request_duration{outcome="success"}) и периодически пересматриваем.
    // acc-7: успешные p50 0.58 с, p99 1.08 с, max 1.09 с, позже - только зависания (~11%) -> 1.3 с (p99 + ~20% запаса).
    // Если для аккаунта не задан - 2 * avg
    private val attemptTimeout = properties.attemptTimeout ?: worstProcessingTime

    // Сколько оплат в секунду реально пропускает аккаунт: упираемся либо в наш rate limiter, либо в окно parallelRequests
    private val rateBound = rateLimitPerSec * 1000.0 / rateLimitWindow.toMillis()
    private val windowBound = parallelRequests * 1000.0 / requestAverageProcessingTime.toMillis()
    private val throughputPerSec = minOf(rateBound, windowBound)

    // Входной лимитер: бронирует каждой принятой оплате момент отправки к провайдеру.
    // Если упираемся в rate limit - то же скользящее окно, что и на выходе, но длиннее на шаг опроса выходного лимитера:
    // к моменту брони разрешение там уже точно освободилось, и запросы не накапливают отставание от расписания.
    // Этот же зазор - запас на разброс доставки, ведь провайдер считает лимит по времени прихода.
    // Если упираемся в окно - parallelRequests отправок за averageProcessingTime (столько освобождается мест в окне)
    private val sendSchedule = SlidingWindowReservations(if (windowBound < rateBound) parallelRequests else rateLimitPerSec)
    private val scheduleWindow = if (windowBound < rateBound) {
        requestAverageProcessingTime
    } else {
        rateLimitWindow + SlidingWindowRateLimiter.POLL_INTERVAL
    }

    // Вызов провайдера асинхронный: поток пула только пишет оплату в базу и отдаёт запрос клиенту, ответа не ждёт.
    // Блокирует его только база, а больше потоков, чем соединений с ней, одновременно не поработают - лишние ждали бы соединение
    override fun parallelism(): Int = dbConnections

    // Берём оплату, только если даже самый долгий ответ после забронированного момента успеет к дедлайну
    override fun reserveSendSlot(deadline: Long): Long? =
        sendSchedule.reserve(now(), scheduleWindow) { slot -> slot + worstProcessingTime.toMillis() <= deadline }

    // Когда запрос с тем же запасом времени до дедлайна уже поместится: ближайший слот минус этот запас
    override fun retryAfter(deadline: Long): Long {
        val now = now()
        val budget = deadline - now - worstProcessingTime.toMillis()
        return maxOf(now + (1000 / throughputPerSec).toLong(), sendSchedule.nextSlot(now, scheduleWindow) - budget)
    }

    override fun performPaymentAsync(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        attemptPayment(paymentId, amount, paymentStartedAt, deadline)
    }

    private fun attemptPayment(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long) {
        logger.warn("[$accountName] Submitting payment request for payment $paymentId")

        val transactionId = UUID.randomUUID()

        // Вне зависимости от исхода оплаты важно отметить что она была отправлена.
        // Это требуется сделать ВО ВСЕХ СЛУЧАЯХ, поскольку эта информация используется сервисом тестирования.
        paymentESService.update(paymentId) {
            it.logSubmission(success = true, transactionId, now(), Duration.ofMillis(now() - paymentStartedAt))
        }

        logger.info("[$accountName] Submit: $paymentId , txId: $transactionId")

        // Слот провайдера держим только на время самого вызова: отпускаем в обработчике ответа
        parallelLimiter.acquire()
        rateLimiter.tickBlocking()

        // Deadline propagation: после дедлайна ответ уже никому не нужен - ни нам, ни провайдеру.
        // Таймаут попытки: долгий хвост ответов обрываем на attemptTimeout (подобран по квантилям, см. выше), чтобы зависший вызов не держал
        // место в окне до самого дедлайна и оставалось время на повтор. Но не дольше, чем осталось до дедлайна
        val timeout = minOf(attemptTimeout, Duration.ofMillis(deadline - now()))
        if (timeout <= Duration.ZERO) {
            parallelLimiter.release()
            finishAttempt(paymentId, amount, paymentStartedAt, deadline, transactionId,
                ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "Deadline exceeded before sending."))
            return
        }

        val request = HttpRequest.newBuilder()
            .uri(URI("http://$paymentProviderHostPort/external/process?serviceName=$serviceName&token=$token&accountName=$accountName&transactionId=$transactionId&paymentId=$paymentId&amount=$amount&timeout=$timeout"))
            .timeout(timeout)
            .POST(HttpRequest.BodyPublishers.noBody())
            .build()

        providerRequests.increment()
        // Замеряем каждый вызов, в том числе оборванный по таймауту
        val startedAt = System.nanoTime()
        // Асинхронный вызов: поток не ждёт ответ провайдера, ответ обработает responseExecutor
        client.sendAsync(request, HttpResponse.BodyHandlers.ofString()).whenCompleteAsync({ response, error ->
            ExecutorTask("provider response for payment $paymentId") {
                parallelLimiter.release()
                val elapsed = System.nanoTime() - startedAt
                val body = if (error != null) {
                    // Таймаут, обрыв соединения и т.п. - попытка заняла слот и успеха не дала
                    logger.error("[$accountName] Payment failed for txId: $transactionId, payment: $paymentId", error)
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, error.message ?: error.javaClass.simpleName)
                } else try {
                    mapper.readValue(response.body(), ExternalSysResponse::class.java)
                } catch (e: Exception) {
                    ExternalSysResponse(transactionId.toString(), paymentId.toString(), false, "HTTP ${response.statusCode()}: ${response.body()}")
                }
                (if (body.result) successLatency else failureLatency).record(elapsed, TimeUnit.NANOSECONDS)
                finishAttempt(paymentId, amount, paymentStartedAt, deadline, transactionId, body)
            }.run()
        }, responseExecutor)
    }

    private fun finishAttempt(paymentId: UUID, amount: Int, paymentStartedAt: Long, deadline: Long, transactionId: UUID, body: ExternalSysResponse) {
        logger.warn("[$accountName] Payment processed for txId: $transactionId, payment: $paymentId, succeeded: ${body.result}, message: ${body.message}")

        // Здесь мы обновляем состояние оплаты в зависимости от результата в базе данных оплат.
        // Это требуется сделать ВО ВСЕХ ИСХОДАХ (успешная оплата / неуспешная / ошибочная ситуация)
        paymentESService.update(paymentId) {
            it.logProcessing(body.result, now(), transactionId, reason = body.message)
        }

        // Ошибки провайдера случайны и не связаны с нагрузкой, поэтому неудачную попытку сразу повторяем, пока не истёк дедлайн.
        // Повтор идёт через те же rate limiter и семафор, что и первая попытка, - лимиты аккаунта не нарушаются
        if (!body.result && now() < deadline) {
            retries.increment()
            attemptPayment(paymentId, amount, paymentStartedAt, deadline)
        }
    }

    override fun price() = properties.price

    override fun isEnabled() = properties.enabled

    override fun name() = properties.accountName

}

public fun now() = System.currentTimeMillis()