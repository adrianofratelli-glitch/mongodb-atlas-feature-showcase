import React, { useEffect, useRef, useState } from 'react'
import { useVisivel } from '../../hooks/usePolling'
import { fmtMs } from '../../lib/formato'

export const MAX_FEED = 40

// Hook de SSE: EventSource sobre /api/... (proxy do Vite → backend :8002).
// Só GET, então o mutation guard não exige o X-Demo-Token.
//
// A reconexão é MANUAL de propósito: o EventSource só refaz a conexão sozinho
// quando o socket cai limpo. Se o backend responder qualquer coisa que não seja
// 200 text/event-stream — um 502 do proxy enquanto a API reinicia, por exemplo —
// ele desiste de vez, e as três colunas ficam mudas até alguém dar F5 no meio da
// apresentação. Aqui a gente fecha e reabre até conseguir.
export const SSE_RETRY_MS = 2000
// Ações que atuavam no ambiente real (restart de connector, DLQ, checkpoint).
// Numa execução gravada não existe alvo: ficam desabilitadas em vez de mentir.
export const SEM_ALVO_NO_REPLAY = 'Indisponível: esta aba reproduz uma execução gravada, não há ambiente para agir'

export function useSse(path, onMessage, enabled = true) {
  const [connected, setConnected] = useState(false)
  const visivel = useVisivel()
  const handler = useRef(onMessage)
  handler.current = onMessage

  useEffect(() => {
    // Aba escondida: fecha. Cada EventSource segura uma das ~6 conexões por
    // host do HTTP/1.1, e três colunas em abas esquecidas esgotam o pool —
    // foi assim que fetches comuns passaram a estourar 30 s de timeout.
    if (!enabled || !visivel) return undefined
    let es = null
    let timer = null
    let vivo = true

    const abrir = () => {
      if (!vivo) return
      es = new EventSource(`/api${path}`)
      es.onopen = () => setConnected(true)
      es.onmessage = (e) => {
        try { handler.current(JSON.parse(e.data)) } catch { /* keepalive ou frame parcial */ }
      }
      es.onerror = () => {
        setConnected(false)
        es.close()
        if (vivo) timer = setTimeout(abrir, SSE_RETRY_MS)
      }
    }
    abrir()

    return () => { vivo = false; clearTimeout(timer); if (es) es.close(); setConnected(false) }
  }, [path, enabled, visivel])

  return connected
}

export const push = (list, item) => [item, ...list].slice(0, MAX_FEED)

export function Stat({ label, value, sub, color }) {
  return (
    <div className="str-stat">
      <div className="str-stat-l">{label}</div>
      <div className="str-stat-v" style={color ? { color } : undefined}>{value}</div>
      {sub && <div className="str-stat-s">{sub}</div>}
    </div>
  )
}

// p50/p95/p99 medidos sobre 100% dos eventos — o que uma squad de plataforma
// olha antes da média.
export function Percentis({ m, color }) {
  return (
    <div className="str-pcts">
      {[['p50', m?.p50], ['p95', m?.p95], ['p99', m?.p99]].map(([k, v]) => (
        <div key={k} className="str-pct">
          <span className="str-pct-k">{k}</span>
          <span className="str-pct-v" style={v != null ? { color } : undefined}>{fmtMs(v)}</span>
        </div>
      ))}
      <div className="str-pct">
        <span className="str-pct-k">ev/s</span>
        <span className="str-pct-v" style={m?.eventos_s ? { color } : undefined}>{m?.eventos_s ?? '—'}</span>
      </div>
    </div>
  )
}

export function LatencyContext({ title, detail, tone }) {
  return (
    <div className={`str-latency-context str-latency-${tone}`}>
      <span>{title}</span>
      <small>{detail}</small>
    </div>
  )
}

export function NotConfigured({ title, detalhe, passos, children }) {
  return (
    <div className="str-offline">
      <div className="str-offline-t">⚠️ {title}</div>
      <div className="str-offline-d">{detalhe}</div>
      <ol className="str-offline-steps">
        {passos.map((p, i) => <li key={i}>{p}</li>)}
      </ol>
      {children}
    </div>
  )
}

// Sparkline de qtd por janela — SVG puro, sem dependência nova.
export function Sparkline({ values }) {
  if (values.length < 2) return <div className="str-spark-empty">aguardando janelas…</div>
  const max = Math.max(...values, 1)
  const step = 100 / (values.length - 1)
  const points = values.map((v, i) => `${(i * step).toFixed(2)},${(28 - (v / max) * 26).toFixed(2)}`).join(' ')
  return (
    <svg className="str-spark" viewBox="0 0 100 28" preserveAspectRatio="none" aria-label="Quantidade por janela">
      <polyline points={points} fill="none" stroke="#765cf8" strokeWidth="1.4" vectorEffect="non-scaling-stroke" />
    </svg>
  )
}
