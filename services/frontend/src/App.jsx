import { useCallback, useEffect, useState } from 'react'
import { createOrder, getPayment, listOrders } from './api'

const CURRENCIES = ['EUR', 'USD', 'GBP']

function randomCustomerId() {
  return crypto.randomUUID()
}

export default function App() {
  const [customerId, setCustomerId] = useState(randomCustomerId())
  const [totalAmount, setTotalAmount] = useState('49.99')
  const [currency, setCurrency] = useState('EUR')
  const [orders, setOrders] = useState([])
  const [payments, setPayments] = useState({})
  const [submitting, setSubmitting] = useState(false)
  const [error, setError] = useState(null)

  const refreshOrders = useCallback(async () => {
    try {
      const data = await listOrders()
      setOrders(data || [])
    } catch (err) {
      setError(err.message)
    }
  }, [])

  const refreshPayments = useCallback(async (orderList) => {
    const updates = await Promise.all(
      orderList.map(async (order) => {
        try {
          const payment = await getPayment(order.id)
          return [order.id, payment]
        } catch {
          return [order.id, null]
        }
      }),
    )
    setPayments((prev) => {
      const next = { ...prev }
      for (const [id, payment] of updates) {
        if (payment) next[id] = payment
      }
      return next
    })
  }, [])

  useEffect(() => {
    refreshOrders()
    const interval = setInterval(refreshOrders, 4000)
    return () => clearInterval(interval)
  }, [refreshOrders])

  useEffect(() => {
    if (orders.length > 0) refreshPayments(orders)
  }, [orders, refreshPayments])

  async function handleSubmit(event) {
    event.preventDefault()
    setSubmitting(true)
    setError(null)
    try {
      await createOrder({ customerId, totalAmount: Number(totalAmount), currency })
      setCustomerId(randomCustomerId())
      await refreshOrders()
    } catch (err) {
      setError(err.message)
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <div className="app">
      <h1>Event-Driven Commerce</h1>
      <p className="subtitle">
        Orders are created by order-service; payment-service charges them asynchronously over
        Kafka. Payment status below is polled, not pushed — expect a short delay after placing an
        order.
      </p>

      <form className="order-form" onSubmit={handleSubmit}>
        <label>
          Customer ID
          <input value={customerId} onChange={(e) => setCustomerId(e.target.value)} required />
        </label>
        <label>
          Amount
          <input
            type="number"
            min="0.01"
            step="0.01"
            value={totalAmount}
            onChange={(e) => setTotalAmount(e.target.value)}
            required
          />
        </label>
        <label>
          Currency
          <select value={currency} onChange={(e) => setCurrency(e.target.value)}>
            {CURRENCIES.map((c) => (
              <option key={c} value={c}>
                {c}
              </option>
            ))}
          </select>
        </label>
        <button type="submit" disabled={submitting}>
          {submitting ? 'Placing order…' : 'Place order'}
        </button>
      </form>

      {error && <p className="error">{error}</p>}

      <h2>Recent orders</h2>
      <table>
        <thead>
          <tr>
            <th>Order</th>
            <th>Customer</th>
            <th>Amount</th>
            <th>Order status</th>
            <th>Payment</th>
          </tr>
        </thead>
        <tbody>
          {orders.map((order) => {
            const payment = payments[order.id]
            return (
              <tr key={order.id}>
                <td title={order.id}>{order.id.slice(0, 8)}</td>
                <td title={order.customer_id}>{order.customer_id.slice(0, 8)}</td>
                <td>
                  {order.total_amount} {order.currency}
                </td>
                <td>{order.status}</td>
                <td className={payment ? `payment-${payment.status}` : 'payment-pending'}>
                  {payment ? payment.status : 'processing…'}
                  {payment?.failure_reason ? ` (${payment.failure_reason})` : ''}
                </td>
              </tr>
            )
          })}
          {orders.length === 0 && (
            <tr>
              <td colSpan="5">No orders yet.</td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  )
}
