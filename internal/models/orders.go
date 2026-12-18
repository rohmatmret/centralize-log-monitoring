package models

import "time"

// OrderStatus represents the lifecycle state of a customer order.
type OrderStatus string

const (
	OrderStatusPending           OrderStatus = "PENDING"
	OrderStatusInventoryReserved OrderStatus = "INVENTORY_RESERVED"
	OrderStatusConfirmed         OrderStatus = "CONFIRMED"
	OrderStatusInventoryFailed   OrderStatus = "INVENTORY_FAILED"
	OrderStatusPaymentFailed     OrderStatus = "PAYMENT_FAILED"
	OrderStatusPaymentTimeout    OrderStatus = "PAYMENT_TIMEOUT"
)

// OrderItem represents a SKU and requested quantity in an order.
type OrderItem struct {
	SKU      string `json:"sku"`
	Quantity int    `json:"quantity"`
}

// CreateOrderRequest is the payload accepted by POST /api/v1/orders.
type CreateOrderRequest struct {
	CustomerID  string      `json:"customer_id"`
	Items       []OrderItem `json:"items"`
	AmountCents int64       `json:"amount_cents"`
	Currency    string      `json:"currency"`
	// Optional deterministic fault simulation hints for testing/demos.
	SimulatePaymentFailure bool `json:"simulate_payment_failure,omitempty"`
	SimulatePaymentTimeout bool `json:"simulate_payment_timeout,omitempty"`
}

// Order represents a tracked customer order in the Order Service.
type Order struct {
	OrderID       string      `json:"order_id"`
	CustomerID    string      `json:"customer_id"`
	Items         []OrderItem `json:"items"`
	AmountCents   int64       `json:"amount_cents"`
	Currency      string      `json:"currency"`
	Status        OrderStatus `json:"status"`
	PaymentID     string      `json:"payment_id,omitempty"`
	FailureReason string      `json:"failure_reason,omitempty"`
	CorrelationID string      `json:"correlation_id,omitempty"`
	TraceID       string      `json:"trace_id,omitempty"`
	CreatedAt     time.Time   `json:"created_at"`
	UpdatedAt     time.Time   `json:"updated_at"`
}

// ReserveInventoryRequest is sent by Order Service to Inventory Service.
type ReserveInventoryRequest struct {
	OrderID string      `json:"order_id"`
	Items   []OrderItem `json:"items"`
}

// ReleaseInventoryRequest is sent by Order Service to Inventory Service on compensation.
type ReleaseInventoryRequest struct {
	OrderID string `json:"order_id"`
	Reason  string `json:"reason,omitempty"`
}

// InventoryResponse is returned by Inventory Service reserve/release endpoints.
type InventoryResponse struct {
	OrderID       string `json:"order_id"`
	Status        string `json:"status"`
	ReservationID string `json:"reservation_id,omitempty"`
	Message       string `json:"message,omitempty"`
}

// PaymentRequest is sent by Order Service to Payment Service.
type PaymentRequest struct {
	OrderID         string `json:"order_id"`
	CustomerID      string `json:"customer_id"`
	AmountCents     int64  `json:"amount_cents"`
	Currency        string `json:"currency"`
	SimulateFailure bool   `json:"simulate_failure,omitempty"`
	SimulateTimeout bool   `json:"simulate_timeout,omitempty"`
}

// PaymentResponse is returned by Payment Service.
type PaymentResponse struct {
	PaymentID     string `json:"payment_id,omitempty"`
	OrderID       string `json:"order_id"`
	Status        string `json:"status"`
	FailureReason string `json:"failure_reason,omitempty"`
	ProcessedInMs int64  `json:"processed_in_ms"`
}

// ErrorResponse is a standardized JSON error body returned by all HTTP APIs.
type ErrorResponse struct {
	Error         string `json:"error"`
	Code          string `json:"code,omitempty"`
	CorrelationID string `json:"correlation_id,omitempty"`
	TraceID       string `json:"trace_id,omitempty"`
}
