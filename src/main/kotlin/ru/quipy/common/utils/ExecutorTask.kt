package ru.quipy.common.utils

import org.slf4j.LoggerFactory

/**
 * Задача для пула потоков, которая не теряет исключения.
 *
 * ExecutorService.submit/schedule оборачивают задачу в FutureTask: исключение сохраняется в Future,
 * а если Future никто не читает, оно пропадает молча. Обёртка ловит и логирует его сама.
 */
class ExecutorTask(
    private val name: String,
    private val block: () -> Unit,
) : Runnable {
    override fun run() {
        try {
            block()
        } catch (e: Exception) {
            logger.error("Task $name failed", e)
        }
    }

    override fun toString() = "ExecutorTask($name)"

    private companion object {
        val logger = LoggerFactory.getLogger(ExecutorTask::class.java)
    }
}
