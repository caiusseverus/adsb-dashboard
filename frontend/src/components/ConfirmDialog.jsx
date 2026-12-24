import { useEffect, useRef, useState } from 'react'
import Dialog from './Dialog'
import { onQuestion } from '../utils/confirm'
import styles from './Dialog.module.css'

/** Shows what confirmAction asks. One of these stands in the page for all of them. */
export default function ConfirmDialog() {
  const [question, setQuestion] = useState(null)
  const asked = useRef(null)
  useEffect(() => onQuestion(next => {
    asked.current?.resolve(false)
    asked.current = next
    setQuestion(next)
  }), [])
  if (!question) return null

  const answer = agreed => {
    if (asked.current !== question) return
    asked.current = null
    setQuestion(null)
    question.resolve(agreed)
  }
  return (
    <Dialog key={question.title} label={question.title} onClose={() => answer(false)}>
      <div className={styles.question}>
        <h2>{question.title}</h2>
        {question.text && <p>{question.text}</p>}
        <div className={styles.actions}>
          <button type="button" autoFocus onClick={() => answer(false)}>{question.keep}</button>
          <button type="button" data-kind="danger" onClick={() => answer(true)}>{question.action}</button>
        </div>
      </div>
    </Dialog>
  )
}
