import React from 'react'
import { fmtMs, num } from '../../lib/formato'
import { SEM_ALVO_NO_REPLAY, Stat, Percentis, LatencyContext, NotConfigured } from './comum'

export function ColunaKafka({ s }) {
  const { replay, kafkaMsgs, kafkaMetrics, kafkaStatus, connectorState, kafkaOk, kafkaQuebrado, reiniciarKafka, reiniciarConsumidorKafka, kafkaPendentes } = s
  return (
    <>
        {/* ── COLUNA 2 ── */}
        <div className="str-col str-col-kafka">
          <div className="str-col-head">
            <span>🔀 Kafka Connector</span>
            <span className={`badge ${kafkaOk ? 'badge-green' : 'badge-yellow'}`}>
              {!connectorState ? '○ verificando'
                : connectorState === 'nao_configurado' ? '○ não configurado'
                : `● ${connectorState}${replay ? ' na gravação' : ''}`}
            </span>
          </div>
          <div className="str-col-body">
            {kafkaQuebrado ? (
              <div className="str-offline">
                <div className="str-offline-t">🔴 Connector com task parada</div>
                <div className="str-offline-d">{kafkaStatus.connector?.detalhe}</div>
                {kafkaStatus.connector?.tasks?.filter(t => t.trace).map(t => (
                  <div key={t.id} className="str-trace">task {t.id}: {t.trace}</div>
                ))}
                <button className="btn btn-default btn-sm" style={{ width: '100%', marginTop: 10 }} onClick={reiniciarKafka} disabled={replay}
                  title={replay ? SEM_ALVO_NO_REPLAY : undefined}>
                  ↻ Reiniciar connector
                </button>
              </div>
            ) : kafkaStatus && !kafkaOk ? (
              <NotConfigured
                title="Kafka não configurado"
                detalhe={kafkaStatus.connector?.detalhe || kafkaStatus.consumidor?.detalhe}
                passos={[
                  <>Suba broker e Connect: <code>./scripts/kafka-local.sh up</code></>,
                  <>Registre o connector: <code>./scripts/setup-kafka-connector.sh</code></>,
                  <>Confirme <code>KAFKA_BROKERS</code> e <code>CONNECT_URL</code> em <code>backend/.env</code></>,
                  <>Ou simplesmente: <code>./bin/overview</code>, que faz os dois</>,
                ]}
              >
                <div className="str-note" style={{ marginTop: 10 }}>
                  Tópico esperado: <code>{kafkaStatus.topico}</code> · brokers <code>{kafkaStatus.brokers}</code>
                </div>
              </NotConfigured>
            ) : (
              <>
                <div className="str-stats">
                  <Stat label="Mensagens" value={num(kafkaMetrics?.mensagens ?? kafkaStatus?.consumidor?.mensagens ?? 0)} color="#00c2eb" />
                  <Stat label="Offset atual" value={num(kafkaMetrics?.offset_atual ?? kafkaStatus?.consumidor?.offset_atual)} sub="partição consumida" />
                  <Stat label="Pendentes" value={num(kafkaPendentes ?? 0)} color={kafkaPendentes ? '#ff4f00' : undefined} sub="backlog pós-commit" />
                </div>
                <LatencyContext tone="kafka" title="Propagação pelo barramento"
                  detail="timestamp persistido → connector → Kafka → observador local" />
                <Percentis m={kafkaMetrics} color="#00c2eb" />
                <div className="str-token">
                  <span className="str-token-l">tópico</span>
                  <code>{kafkaStatus?.topico}</code>
                </div>
                <div className="str-token">
                  <span className="str-token-l">connectors</span>
                  <code>{kafkaStatus?.connector?.connectors ?? '—'} × 1 task · {kafkaStatus?.particoes_consumo ?? '—'} partições</code>
                </div>
                <button className="btn btn-default btn-sm" style={{ width: '100%' }} onClick={reiniciarConsumidorKafka} disabled={replay}
                  title={replay ? SEM_ALVO_NO_REPLAY : undefined}>
                  ↻ Reiniciar consumidor pelo offset
                </button>
                <div className="str-feed">
                  {kafkaMsgs.length === 0 && <div className="str-empty">Connector RUNNING. Aguardando mensagens no tópico…</div>}
                  {kafkaMsgs.map((m, i) => (
                    <div key={`${m.offset}-${i}`} className="str-row">
                      <span className="str-pill">{m.tipo}</span>
                      <span className="str-row-main">{m.uf} · offset {num(m.offset)}</span>
                      <span className="str-row-ms">{fmtMs(m.latency_ms)}</span>
                    </div>
                  ))}
                </div>
              </>
            )}
            <div className="str-note">
              O source connector usa <strong>change stream por baixo</strong> — o que ele acrescenta é
              <strong> gestão de offset</strong> e entrega no barramento. O connector inicia em
              <code> startup.mode=latest</code> e publica heartbeats; o observador usa um
              <code> group.id</code> estável e confirma offsets periodicamente.
            </div>
            <div className="str-note">
              Nesta PoV a key publicada é a <strong>document key do MongoDB</strong> e o valor é JSON sem contrato
              de Schema Registry. Em produção PIX, <strong>chave, particionamento e schema versionado</strong> são
              decisões explícitas: a key define o escopo de ordenação, e troca de schema precisa ser compatível
              com todos os consumidores. Offset não elimina duplicidade de negócio.
            </div>
            <div className="str-note">
              Um connector é suficiente para provar o conceito. Connectors adicionais com filtros disjuntos são
              apenas um experimento; não são apresentados como partições nativas ou sizing de produção.
              O ambiente local usa broker único e sem TLS/SASL — HA, ACL e Schema Registry ficam explicitamente fora do escopo.
            </div>
          </div>
        </div>
    </>
  )
}
