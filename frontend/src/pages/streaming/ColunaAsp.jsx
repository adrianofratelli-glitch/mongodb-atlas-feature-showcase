import React from 'react'
import QueryBlock from '../../components/QueryBlock'
import { fmtEscala, fmtReaisEscala, num } from '../../lib/formato'
import { SEM_ALVO_NO_REPLAY, Stat, Percentis, LatencyContext, NotConfigured, Sparkline } from './comum'

export function ColunaAsp({ s }) {
  const { replay, janelas, dlq, aspMetrics, aspStatus, contrato, dlqResumo, aspOk, aspPendentes, janelaSegundos, injectInvalid, reprocessarDlq, reiniciarAspCheckpoint } = s
  return (
    <>
        {/* ── COLUNA 3 ── */}
        <div className="str-col str-col-asp">
          <div className="str-col-head">
            <span>🪟 Atlas Stream Processing</span>
            <span className={`badge ${aspOk ? 'badge-green' : 'badge-yellow'}`}>
              {!aspStatus ? '○ verificando' : aspOk ? (replay ? '● ativo na gravação' : '● processor ativo') : '○ não configurado'}
            </span>
          </div>
          <div className="str-col-body">
            {aspStatus && !aspOk ? (
              <NotConfigured
                title="Atlas Stream Processing não configurado"
                detalhe={aspStatus.detalhe}
                passos={[
                  <>Crie uma Stream Processing Instance no Atlas e uma conexão para o cluster desta PoV</>,
                  <>Preencha <code>ASP_CONNECTION_STRING</code> e <code>ASP_ENABLED=true</code> em <code>backend/.env</code></>,
                  <>Crie o processor: <code>mongosh "$ASP_CONNECTION_STRING" --file scripts/setup-asp.js</code></>,
                ]}
              >
                <QueryBlock label="Ver o pipeline do processor" query={aspStatus.pipeline || ''} />
              </NotConfigured>
            ) : (
              <>
                <div className="str-stats">
                  <Stat label="Agregadas" value={fmtEscala(aspStatus?.transacoes_agregadas)} color="#765cf8"
                    sub={`${num(aspStatus?.janelas)} janelas de ${janelaSegundos} s`} />
                  <Stat label="Volume" value={fmtReaisEscala(aspStatus?.volume_agregado)} sub="somado pelo processor" />
                  <Stat label="DLQ" value={num(aspStatus?.dlq ?? 0)} color={(aspStatus?.dlq ?? 0) ? '#ff4f00' : undefined} sub="rejeitados" />
                  <Stat label="Pendentes" value={num(aspPendentes ?? 0)} color={aspPendentes ? '#ff4f00' : undefined} sub="janela ou backlog" />
                </div>
                {aspStatus?.runtime?.disponivel && (
                  <div className="str-token">
                    <span className="str-token-l">checkpoint / watermark</span>
                    <code>
                      lag {num(aspStatus.runtime.lag_oplog_s ?? 0)}s · estado {fmtEscala(aspStatus.runtime.state_bytes ?? 0)}B
                      {aspStatus.runtime.watermark ? ` · ${String(aspStatus.runtime.watermark).slice(11, 19)} UTC` : ''}
                    </code>
                  </div>
                )}
                {aspStatus?.drenando_backlog ? (
                  <div className="str-alert">
                    ⏳ Processor <strong>drenando backlog</strong> — a última janela fechada tem
                    {' '}{Math.round(aspStatus.atraso_s)}s de atraso. Os percentis abaixo medem a fila, não o regime.
                    Aperte <strong>Reset</strong> para começar limpo.
                  </div>
                ) : (
                  <>
                    <LatencyContext tone="asp" title="Latência da materialização"
                      detail={`fim da janela → $merge → tela; a janela de ${janelaSegundos}s é intencional`} />
                    <Percentis m={aspMetrics} color="#765cf8" />
                  </>
                )}
                <Sparkline values={janelas.slice(0, 24).map(j => j.qtd || 0).reverse()} />
                <div className="str-dlq-acoes">
                  <button className="btn btn-default btn-xs" onClick={() => injectInvalid(1)} disabled={replay}
                    title={replay ? SEM_ALVO_NO_REPLAY : undefined}>🧪 1 inválido</button>
                  <button className="btn btn-default btn-xs" onClick={() => injectInvalid(1000)} disabled={replay}
                    title={replay ? SEM_ALVO_NO_REPLAY : undefined}>🧪 1.000</button>
                  <button className="btn btn-default btn-xs" onClick={reprocessarDlq} disabled={replay || !dlqResumo?.total}
                    title={replay ? SEM_ALVO_NO_REPLAY : undefined}>
                    ♻️ Reprocessar
                  </button>
                  <button className="btn btn-default btn-xs" onClick={reiniciarAspCheckpoint} disabled={replay}
                    title={replay ? SEM_ALVO_NO_REPLAY : undefined}>
                    ↻ Restart por checkpoint
                  </button>
                </div>
                {dlqResumo?.total > 0 && (
                  <div className="str-alert">
                    <strong>{num(dlqResumo.total)}</strong> na DLQ e o processor <strong>continuou rodando</strong>.
                    {dlqResumo.por_motivo?.[0] && (
                      <div style={{ marginTop: 4, fontSize: 11 }}>
                        motivo: <code>{dlqResumo.por_motivo[0].motivo}</code>
                      </div>
                    )}
                    <div style={{ marginTop: 4, fontSize: 11 }}>
                      Reprocessar corrige e reinsere com o mesmo <code>endToEndId</code> — rodar duas vezes não duplica.
                    </div>
                  </div>
                )}
                <div style={{ overflowX: 'auto' }}>
                  <table className="lg-table">
                    <thead><tr><th>UF</th><th>Qtd</th><th>Volume</th><th>Valores altos</th><th>Maior</th></tr></thead>
                    <tbody>
                      {janelas.slice(0, 8).map((j, i) => (
                        <tr key={i}>
                          <td>{j.uf}</td><td>{num(j.qtd)}</td>
                          {/* forma compacta: a coluna é estreita e o valor cheio era cortado */}
                          <td style={{ fontFamily: 'var(--font-mono)' }}>{fmtReaisEscala(j.volume)}</td>
                          <td style={{ color: j.alertas_valor_alto ? '#ff4f00' : undefined }}>{num(j.alertas_valor_alto ?? 0)}</td>
                          <td style={{ fontFamily: 'var(--font-mono)' }}>{fmtReaisEscala(j.maior_valor)}</td>
                        </tr>
                      ))}
                      {janelas.length === 0 && <tr><td colSpan={5} className="str-empty">Aguardando a primeira janela fechar ({janelaSegundos} s)…</td></tr>}
                    </tbody>
                  </table>
                </div>
                {dlq.length > 0 && (
                  <div className="str-alert">
                    {dlq.length} documento(s) foram para a <strong>DLQ</strong> em <code>{aspStatus?.colecao_dlq}</code> —
                    o processor continuou rodando.
                  </div>
                )}
              </>
            )}
            <div className="str-note">
              A latência aqui é do <strong>fecho da janela</strong> (última transação agregada → resultado na tela),
              não de um evento individual: são coisas diferentes de propósito.
            </div>
            <div className="str-note">
              A janela usa <strong>event time</strong> e aceita 2 s de atraso. Ela fecha quando o
              <strong> watermark avança</strong>; se a fonte ficar ociosa, a última janela pode permanecer aberta.
              Documento que chega tarde demais é contabilizado na DLQ, não silenciosamente descartado.
            </div>
            {/* O contrato fica onde ele é aplicado. Mostrá-lo antes da injeção
                é o que transforma "foi para a DLQ" em "foi para a DLQ porque
                violou ISTO, que você acabou de ler". */}
            {contrato && (
              <details className="str-note-details">
                <summary>Contrato do evento publicado <span>e o que acontece quando ele é violado</span></summary>
                <div style={{ overflowX: 'auto' }}>
                  <table className="str-contrato">
                    <thead><tr><th>campo</th><th>tipo</th><th>papel</th></tr></thead>
                    <tbody>
                      {contrato.campos.map((c) => (
                        <tr key={c.campo}>
                          <td><code>{c.campo}</code>{c.obrigatorio && ' *'}</td>
                          <td><code>{c.tipo}</code></td>
                          <td>{c.nota}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
                <div className="str-note" style={{ marginTop: 8 }}>
                  Aplicado pelo <code>$validate</code> do processor <code>{contrato.processor}</code>,
                  com <code>validationAction: dlq</code>. {contrato.politica} Chave no Kafka:{' '}
                  {contrato.chave_kafka} · {contrato.formato}.
                </div>
                <div className="str-note">{contrato.fora_de_escopo}</div>
              </details>
            )}
            <div className="str-note">
              <strong>Valores altos</strong> é um sinal operacional simples (PIX ≥ R$ 5 mil), não um motor antifraude.
              Ele prova que o mesmo pipeline pode manter estado de janela e produzir indicadores acionáveis sem mover o fluxo para batch.
            </div>
            <div className="str-note">
              O processor faz <code>$merge</code> em <code>pix.metricas_janela</code> e o backend
              <strong> assiste essa coleção com um change stream</strong>: o resultado do ASP chega nesta tela
              pela mecânica da coluna 1. Um processor tem um único sink terminal; fan-out adicional usa
              processadores encadeados ou consumidores da coleção materializada.
            </div>
          </div>
        </div>
    </>
  )
}
