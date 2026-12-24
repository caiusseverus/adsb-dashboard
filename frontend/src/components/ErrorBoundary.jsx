import { Component } from 'react'
import styles from './ErrorBoundary.module.css'

/**
 * Keeps an error in one part of the page from removing the rest of the app.
 *
 * Props:
 *   resetKey — the part is tried again when this changes
 *   message  — shown in place of the part. An error with a `userMessage` shows that instead
 *   onClose  — for a part drawn over the page: floats the message, with a Close button
 */
export default class ErrorBoundary extends Component {
  state = { error: null }

  static getDerivedStateFromError(error) {
    return { error: error ?? new Error('Unknown error') }
  }

  componentDidUpdate(previous) {
    if (this.state.error && previous.resetKey !== this.props.resetKey) this.setState({ error: null })
  }

  render() {
    const { error } = this.state
    const { message = 'This page could not be loaded.', onClose, children } = this.props
    if (!error) return children
    return (
      <div className={onClose ? styles.floating : styles.wrap} role="alert">
        <span>{error.userMessage ?? message}</span>
        <button type="button" onClick={() => window.location.reload()}>Reload</button>
        {onClose && <button type="button" onClick={onClose}>Close</button>}
      </div>
    )
  }
}
