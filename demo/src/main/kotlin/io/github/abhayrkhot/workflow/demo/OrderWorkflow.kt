package io.github.abhayrkhot.workflow.demo

import io.github.abhayrkhot.workflow.core.RetryPolicy
import io.github.abhayrkhot.workflow.core.workflow

const val INVENTORY = "inventory"
const val PAYMENT = "payment"
const val SHIPPING = "shipping"

private val quick = RetryPolicy(maxAttempts = 6, initialBackoffMs = 100, maxBackoffMs = 5_000)

/** Input: `{"sku", "quantity", "customer", "amount", "destination"}`. */
val orderWorkflow = workflow("order", 1) {
    step("reserve-stock", queue = INVENTORY) {
        retry = quick
        handlerTimeoutMs = 5_000
        scheduleToCloseMs = 30_000
        compensateWith("release-stock", scheduleToCloseMs = 30_000)
    }
    step("charge-customer", queue = PAYMENT) {
        retry = quick
        handlerTimeoutMs = 5_000
        scheduleToCloseMs = 30_000
        compensateWith("refund-customer", scheduleToCloseMs = 30_000)
    }
    step("create-shipment", queue = SHIPPING) {
        retry = quick
        handlerTimeoutMs = 5_000
        scheduleToCloseMs = 30_000
        compensateWith("cancel-shipment", scheduleToCloseMs = 30_000)
    }
}
