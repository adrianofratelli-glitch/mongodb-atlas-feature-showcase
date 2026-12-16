import React from 'react'
import { fmtBRL, fmtMs, num } from '../../lib/formato'

export function Integridade({ s }) {
  const { replay, cenario, aspStatus, leitura, reconciliacao, folga } = s
  return (
    <>
      {/* Prova de integridade da execução, sem extrapolar capacidade */}
      <div className="card" style={{ padding: '18px 20px' }}>
        <div style={{ display: 'flex', justifyContent: 'space-between', gap: 12, flexWrap: 'wrap' }}>
          <div>
            <div style={{ fontWeight: 700, fontSize: 15 }}>Reconciliação ponta a ponta</div>
            <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 3 }}>
              {reconciliacao?.run_id
                ? <>execução <code>{reconciliacao.run_id}</code></>
                : 'Inicie o gerador para criar uma execução identificável.'}
            </div>
          </div>
          {reconciliacao?.final && (
            <span className={`badge ${reconciliacao.final === 'reconciliado' ? 'badge-green' : 'badge-yellow'}`}>
              {reconciliacao.final === 'reconciliado' ? '✓ reconciliado' : '◌ drenando'}
            </span>
          )}
        </div>
        {/* O veredito em números absolutos: volume, perdas e o tier em que isso
            rodou. Sem comparação com nenhuma instituição — cada plateia faz a
            própria conta a partir da escala de referência do BCB. */}
        {!replay && reconciliacao?.final === 'reconciliado' && reconciliacao?.fonte?.inseridas > 0 && (
          <div className="str-veredito">
            <div>
              <span>{num(reconciliacao.fonte.inseridas)}</span>
              <small>transações nesta execução</small>
            </div>
            <div>
              <span style={{ color: '#00ED64' }}>0</span>
              <small>perdidas · conferido nos três caminhos</small>
            </div>
            <div>
              <span style={{ color: '#00ED64' }}>R$ {fmtBRL(reconciliacao.fonte.valor)}</span>
              <small>
                valor conferido ao centavo
                {reconciliacao.conferencia?.digest_calculado
                  ? <> · mesmo conteúdo por documento (<code>{String(reconciliacao.conferencia.digest_fonte).slice(0, 16)}</code>)</>
                  : null}
              </small>
            </div>
            <div>
              <span>{cenario?.ambiente?.cluster || '—'}{aspStatus?.tier ? ` + ${aspStatus.tier}` : ''}</span>
              <small>tier em que esta execução rodou</small>
            </div>
          </div>
        )}
        {/* O que a execução custou no cluster. Sem esta linha, "2.400 TPS" é
            lido como teto do Atlas, quando o teto costuma estar no gerador ou
            na rede do apresentador. Com ela, o par (TPS, %CPU, tier) é o único
            número desta tela que sobrevive a uma conversa de capacidade — e
            mesmo assim não é sizing, o que está dito na própria tela. */}
        {!replay && folga?.estado === 'ok' && folga.veredito !== 'sem_execucao' && (
          <div className="str-folga">
            <div className="str-folga-nums">
              <div>
                <span>{folga.tps_pico ? num(Math.round(folga.tps_pico)) : '—'}</span>
                <small>TPS entregues (pico medido)</small>
              </div>
              <div>
                <span style={{
                  color: folga.cpu_max_pct == null ? undefined
                    : folga.cpu_max_pct < 30 ? '#00ED64' : folga.cpu_max_pct < 70 ? '#f5c518' : '#ff6960',
                }}>
                  {folga.cpu_max_pct != null ? `${folga.cpu_max_pct.toFixed(1)}%` : '—'}
                </span>
                <small>CPU do primário, pico na execução</small>
              </div>
              <div>
                <span>{folga.tier || '—'}</span>
                <small>tier que absorveu esta carga</small>
              </div>
            </div>
            <p className="str-folga-detalhe">{folga.detalhe}</p>
            <p className="str-folga-nota">{folga.nota}</p>
          </div>
        )}
        {reconciliacao?.fonte && (
          <div className="str-neg" style={{ marginTop: 14 }}>
            {[
              ['Fonte Atlas', reconciliacao.fonte.inseridas, 0,
                reconciliacao.final === 'reconciliado',
                reconciliacao.gerador_ativo ? 'escritas confirmadas até agora' : 'total persistido da execução',
                reconciliacao.fonte],
              ['Change Streams', reconciliacao.change_streams.unicos, reconciliacao.change_streams.pendentes, reconciliacao.change_streams.reconciliado, null, reconciliacao.change_streams],
              ['Kafka', reconciliacao.kafka.unicos, reconciliacao.kafka.pendentes, reconciliacao.kafka.reconciliado, null, reconciliacao.kafka],
              ['ASP + DLQ', reconciliacao.asp.contabilizadas, reconciliacao.asp.pendentes, reconciliacao.asp.reconciliado, null, reconciliacao.asp],
            ].map(([label, value, pending, ok, status, canal]) => (
              <div className="str-neg-c" key={label}>
                <div className="str-neg-k">{label}</div>
                <div className="str-neg-v" style={ok ? { color: '#00ED64' } : undefined}>{num(value)}</div>
                <div className="str-neg-s">{status || (ok ? 'contagem fechada' : `${num(pending)} ainda pendente(s)`)}</div>
                {/* Contagem sozinha não prova integridade: um documento trocado
                    por outro mantém o total. Valor e digest de conteúdo ficam ao lado do
                    número, não num rodapé — é o que um time de pagamentos
                    confere antes de acreditar no volume. */}
                {canal?.valor != null && (
                  <div className="str-neg-conf">
                    <span className={canal.valor_confere ? 'ok' : 'pend'}>
                      R$ {fmtBRL(canal.valor)}
                    </span>
                    {canal.digest_confere != null && (
                      <span className={canal.digest_confere ? 'ok' : 'pend'} title="SHA-256 do conteúdo de cada documento, agregado em ordem de endToEndId: só bate quando todos os campos de todos os documentos são iguais aos da fonte">
                        {canal.digest_confere ? '✓ conteúdo' : '○ conteúdo'}
                      </span>
                    )}
                    {label === 'ASP + DLQ' && canal.tolerancia_valor != null && (
                      <span className="tol" title="O ASP arredonda o volume em cada janela fechada">
                        ±R$ {fmtBRL(canal.tolerancia_valor)}
                      </span>
                    )}
                  </div>
                )}
              </div>
            ))}
            <div className="str-neg-c">
              <div className="str-neg-k">Sinais de valor alto</div>
              <div className="str-neg-v" style={reconciliacao.asp.alertas_valor_alto ? { color: '#ff4f00' } : undefined}>
                {num(reconciliacao.asp.alertas_valor_alto)}
              </div>
              <div className="str-neg-s">produzidos pelo ASP nas janelas</div>
            </div>
            <div className="str-neg-c">
              <div className="str-neg-k">Consulta por endToEndId</div>
              <div className="str-neg-v" style={leitura?.p50 != null ? { color: '#00ED64' } : undefined}>
                {leitura?.p50 != null ? fmtMs(leitura.p50) : '—'}
              </div>
              <div className="str-neg-s">{leitura?.p95 != null ? `p95 ${fmtMs(leitura.p95)}` : 'aguardando execução'}</div>
            </div>
          </div>
        )}
        {/* Um arquiteto de pagamentos precisa desta linha ANTES de qualquer
            número de throughput: entrega ao menos uma vez é a semântica real, e
            a chave única é o que a torna segura. Estava só num rodapé. */}
        {/* Três perguntas diferentes, e só a primeira é sobre quantidade.
            Contagem igual com valor diferente é transformação errada no
            caminho; contagem e valor iguais com conjunto diferente é troca de
            documento. Um banco pergunta as três. */}
        <div className="str-garantia">
          <span className="str-garantia-tag">o que é conferido</span>
          <span>
            <strong>Contagem</strong> de documentos, <strong>soma</strong> dos valores em centavos e
            {' '}<strong>digest de conteúdo</strong>: SHA-256 da forma canônica de cada documento (todos os campos),
            agregado em ordem de <code>endToEndId</code> e comparado com a fonte. A soma sozinha não prova que nada
            mudou (valores que se compensam mantêm o total); é o digest que compara documento a documento. A forma
            canônica compara o valor, não o tipo BSON
            {reconciliacao?.conferencia?.digest_estado === 'acima_do_limite'
              ? <> · não calculado acima de {num(reconciliacao.conferencia.limite_digest)} documentos</>
              : reconciliacao?.conferencia?.digest_estado === 'aguardando_fim_da_execucao'
                ? <> · calculado quando o gerador parar</>
                : reconciliacao?.conferencia?.digest_estado === 'indisponivel'
                  ? <> · leitura da fonte indisponível agora (Atlas instável); recalcula na próxima consulta</>
                  : null}.
            O ASP entrega agregado por janela: confere por contagem e valor, dentro do arredondamento
            declarado de cada janela, e não tem documento para comparar.
          </span>
        </div>

        <div className="str-garantia">
          <span className="str-garantia-tag">semântica de entrega</span>
          <span>
            Change Streams e Kafka entregam <strong>ao menos uma vez</strong>: depois de uma retomada, o mesmo
            evento pode chegar de novo. O índice único em <code>endToEndId</code> é o que torna o reprocessamento
            seguro na origem. Efeitos externos exigem idempotência própria; duplicatas observadas são contadas nesta execução.
            No Kafka, a ordem de entrega vale <strong>dentro da partição</strong> (<code>particao</code>, derivada do pagador),
            não entre partições.
          </span>
        </div>

        {/* As ressalvas são necessárias, mas quem pergunta por elas pergunta
            depois de ver os números — não por cima deles. */}
        <details className="str-note-details" style={{ marginTop: 12 }}>
          <summary>Como ler estes números</summary>
          <div className="str-note" style={{ marginTop: 8 }}>
            O estado final só fica verde quando a mesma execução está contabilizada nos três caminhos. Em event time,
            parar a fonte não força a última janela a fechar: ela depende do avanço do watermark. Durante o fluxo,
            “pendente” significa backlog ou janela ainda aberta, não evidência de perda.
            Durante a execução, snapshots coletados em instantes diferentes podem divergir momentaneamente. Os contadores
            de CS/Kafka pertencem ao processo {replay ? 'da gravação; Atlas, ASP e DLQ foram consultados no banco durante a captura.' :
              'atual da API; Atlas, ASP e DLQ são consultados no banco ao vivo.'}
          </div>
        </details>
      </div>
    </>
  )
}
