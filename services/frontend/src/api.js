const ORDER_SERVICE_URL = import.meta.env.VITE_ORDER_SERVICE_URL || 'http://localhost:8000'
const PAYMENT_SERVICE_URL = import.meta.env.VITE_PAYMENT_SERVICE_URL || 'http://localhost:8001'

async function request(url, options) {
  const response = await fetch(url, options)
  if (response.status === 404) return null
  if (!response.ok) {
    const body = await response.text()
    throw new Error(`${response.status}: ${body}`)
  }
  return response.json()
}

export function createOrder({ customerId, totalAmount, currency }) {
  return request(`${ORDER_SERVICE_URL}/orders`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      customer_id: customerId,
      total_amount: totalAmount,
      currency,
    }),
  })
}

export function listOrders() {
  return request(`${ORDER_SERVICE_URL}/orders`)
}

export function getPayment(orderId) {
  return request(`${PAYMENT_SERVICE_URL}/payments/${orderId}`)
}
