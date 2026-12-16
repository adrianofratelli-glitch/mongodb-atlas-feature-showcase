import React from 'react'
import { fmtDataGravacao, fmtMs } from '../../lib/formato'

export function Cenario({ s }) {
  const { setModo, replay, setSessaoLive, preparando, manifest, cenario, rede, gen, aspStatus } = s
  return (
    <>
      {/* Enredo + escala do cenário */}
      <div className="card str-hero">
        <div className="str-hero-copy">
          <div style={{ fontWeight: 700, fontSize: 15, marginBottom: 6 }}>Uma escrita confirmada, três formas de consumo</div>
          <div style={{ fontSize: 12.5, color: 'var(--text-primary)', lineHeight: 1.55 }}>
          <code>pix.transacoes</code> alimenta Change Streams, Kafka Connector e Atlas Stream Processing.
          Sem dual-write na aplicação; a reconciliação confere os resultados desta execução.
          </div>
          {/* A prosa longa cabe na fala do apresentador; na tela ela competia
              com as três colunas, que são a evidência. Fica um clique atrás. */}
          <details className="str-hero-mais">
            <summary>Contexto e premissas</summary>
            <p>
              Sem pipeline de cópia, sem job noturno, sem uma segunda base para análise: as três colunas consomem
              <strong> a mesma mudança</strong> — dentro da aplicação (Change Streams), no barramento para o
              ecossistema (Kafka Connector) e num processador gerenciado com janela e estado (ASP).
            </p>
            <p>
              No Data Explorer, acompanhe <code>pix</code> → <code>transacoes</code>;
              <code>pix_poc.pix_transactions</code> é outra collection e não recebe esta carga.
            </p>
            <p>
              Workload sintético, mecanismos reais · <code>run_id</code> reconcilia os três caminhos ·
              TPS e latência valem apenas para esta execução.
            </p>
          </details>
        </div>
        <div className="str-env-compact">
          <div><span>Cluster</span><strong>{cenario?.ambiente?.cluster || '—'}</strong></div>
          <div><span>ASP</span><strong>{aspStatus?.tier || '—'}</strong></div>
          <div><span>Cursores</span><strong>{cenario?.ambiente?.particoes_consumo || '—'}</strong></div>
          <div><span>RTT local</span><strong>{fmtMs(rede?.rtt_ms)}</strong></div>
        </div>
      </div>

      <div className="str-selo-linha" style={{ justifyContent: 'space-between', flexWrap: 'wrap', gap: 10 }}>
        <span className="str-selo-txt">
          <strong>Modo da demonstração:</strong> ao vivo é o caminho principal; replay é contingência.
        </span>
        <span style={{ display: 'flex', gap: 6 }}>
          <button className={`btn btn-sm ${!replay ? 'btn-primary' : ''}`} onClick={() => setModo('live')} disabled={preparando || gen?.running || gen?.stopping}>
            ● Ao vivo
          </button>
          <button className={`btn btn-sm ${replay ? 'btn-primary' : ''}`} onClick={() => { setSessaoLive(false); setModo('replay') }} disabled={preparando || gen?.running || gen?.stopping}>
            ▶ Replay de segurança
          </button>
        </span>
      </div>

      {/* Transparencia e parte da evidencia: replay nunca parece live. */}
      {replay && manifest?.disponivel && (
        <div className="str-selo-linha">
          <span className="str-selo-tag">execução real gravada</span>
          <span className="str-selo-txt">
            {fmtDataGravacao(manifest.gravado_em)} · <code>{manifest.run_id}</code> · reprodução sem escrita no Atlas
          </span>
        </div>
      )}
      {replay && manifest && !manifest.disponivel && (
        <div className="str-selo-linha">
          <span className="str-selo-tag str-selo-tag-alerta">sem gravação</span>
          <span className="str-selo-txt">
            rode <code>python scripts/capture_replay.py</code> com o ambiente ligado
          </span>
        </div>
      )}
      {/* Só um payload de /status responde por `write_ack`. Avaliar a ausência
          dele em qualquer outro payload — o do /start, por exemplo — acendia um
          alerta vermelho de backend desatualizado no meio de uma demo saudável. */}
      {!replay && gen && Object.prototype.hasOwnProperty.call(gen, 'tps_medido')
        && !Object.prototype.hasOwnProperty.call(gen, 'write_ack') && (
        <div className="str-selo-linha">
          <span className="str-selo-tag str-selo-tag-alerta">backend desatualizado</span>
          <span className="str-selo-txt">reinicie o <code>overview</code> para habilitar ACK Atlas e o cenário padrão de 8.000 TPS</span>
        </div>
      )}
    </>
  )
}
