import React from 'react'
import { fmtBRL, fmtMs, num } from '../../lib/formato'
import { SEM_ALVO_NO_REPLAY, Stat, Percentis, LatencyContext } from './comum'

export function ColunaChangeStreams({ s }) {
  const { replay, cenario, csEvents, csState, csMetrics, observar, csConnected, dropResume, oplog, csPendentes } = s
  return (
    <>
        {/* ── COLUNA 1 ── */}
        <div className="str-col str-col-cs">
          <div className="str-col-head">
            <span>🍃 Change Streams</span>
            <span className={`badge ${csConnected ? 'badge-green' : 'badge-yellow'}`}>
              {csConnected ? (replay ? '● reproduzindo' : '● ao vivo') : (observar ? '○ conectando' : '○ em espera')}
            </span>
          </div>
          <div className="str-col-body">
            <div className="str-stats">
              <Stat label="Eventos" value={num(csState.eventos)} color="#00ED64" />
              <Stat label="Recuperados" value={num(csState.recuperados)} color={csState.recuperados ? '#00ED64' : undefined} sub="via resume token" />
              <Stat label="Pendentes" value={num(csPendentes ?? 0)} color={csPendentes ? '#ff4f00' : undefined} sub="backlog pós-commit" />
            </div>
            <LatencyContext tone="cs" title="Propagação pós-commit"
              detail="timestamp persistido → worker da aplicação; não é tempo de liquidação" />
            <Percentis m={csMetrics} color="#00ED64" />
            <div className="str-token">
              <span className="str-token-l">resume token</span>
              <code>{csState.token || '—'}</code>
            </div>
            <div className="str-token">
              <span className="str-token-l">janela do oplog</span>
              <code title={oplog?.detalhe}>
                {oplog?.janela_min != null
                  ? `${(oplog.janela_min / 60).toFixed(1).replace('.', ',')} h de queda recuperável`
                  : '—'}
              </code>
            </div>
            {csState.fase === 'derrubado' && (
              <div className="str-alert">Cursor derrubado — o gerador continua escrevendo. Reabrindo em 3 s com <code>resume_after</code>…</div>
            )}
            <button className="btn btn-default btn-sm" style={{ width: '100%' }}
              onClick={dropResume} disabled={replay || csState.fase === 'derrubado'}
              title={replay ? SEM_ALVO_NO_REPLAY : undefined}>
              ⚡ Derrubar e retomar
            </button>
            <div className="str-feed">
              {csEvents.length === 0 && <div className="str-empty">Inicie o gerador para ver eventos.</div>}
              {csEvents.map((e, i) => (
                <div key={`${e.endToEndId}-${i}`} className={`str-row${e.recuperado ? ' recovered' : ''}`}>
                  <span className="str-pill">{e.recuperado ? 'RECUPERADO' : e.tipo}</span>
                  <span className="str-row-main">{e.uf} · R$ {fmtBRL(e.valor)}</span>
                  <span className="str-row-ms">{fmtMs(e.latency_ms)}</span>
                </div>
              ))}
            </div>
            <div className="str-note">
              <strong>Duplicados recebidos: {num(csMetrics?.duplicados ?? csState.duplicados ?? 0)}.</strong>{' '}
              A entrega é <strong>at-least-once</strong>: retomar por um token anterior pode reentregar evento.
              Por isso o consumidor precisa ser <strong>idempotente</strong> — aqui a chave é o
              <code> endToEndId</code>, e a agregação do ASP grava com <code>_id</code> determinístico
              (janela+uf+tipo), então reprocessar substitui em vez de somar duas vezes.
            </div>
            <div className="str-note">
              A recuperação vale <strong>enquanto o ponto de retomada estiver no oplog</strong> —
              {replay ? 'na gravação' : 'hoje'} {oplog?.janela_min != null ? `${(oplog.janela_min / 60).toFixed(1).replace('.', ',')} h` : '—'}{' '}
              ({oplog?.detalhe}). É o prazo real da garantia, não uma promessa aberta.
            </div>
            <div className="str-note">
              O feed acima é uma <strong>amostra</strong> do fluxo (a aba não renderiza milhares de linhas por segundo) —
              contadores e percentis cobrem <strong>100% dos eventos</strong>, medidos no backend.
              Todo evento recuperado aparece, nenhum é suprimido.
            </div>
            <div className="str-note">
              Roda <strong>dentro da aplicação</strong>, sem infraestrutura extra. Em compensação, o
              <strong> resume token é responsabilidade sua</strong>. Aqui cada cursor persiste o checkpoint em
              <code> pix.consumer_checkpoints</code>; falhas transitórias retomam dele e podem reentregar, nunca avançar no escuro.
              Os {cenario?.ambiente?.particoes_consumo ?? '—'} cursores com filtros disjuntos são uma técnica demonstrativa,
              não equivalem a partições Kafka nem constituem recomendação de sizing.
            </div>
          </div>
        </div>
    </>
  )
}
