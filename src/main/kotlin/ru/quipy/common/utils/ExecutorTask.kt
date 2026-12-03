package ru.quipy.common.utils

import org.slf4j.LoggerFactory

// Логирует исключение задачи: submit/schedule иначе молча оставят его в непрочитанном Future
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
