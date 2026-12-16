import React from 'react'
import { fmtMs, num } from '../../lib/formato'
import { Stat } from './comum'

export function Gerador({ s }) {
  const { replay, preparando, avisoPlay, manifest, cenario, rede, tpsSelecionado, setTpsSelecionado, setModoSelecionado, gen, falha, falhaMsg, iniciar, stopGen, derrubarConnector, forcarFailover, injetarSchemaIncompativel, injetarInvalido, resetExecucao, modoIndividual } = s
  return (
    <>
      {/* Gerador */}
      <div className="card str-generator">
        <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 12, flexWrap: 'wrap', marginBottom: 10 }}>
          <div>
            <div style={{ fontWeight: 700, fontSize: 15 }}>Fluxo PIX da execução</div>
            <div style={{ fontSize: 12, color: 'var(--text-secondary)', marginTop: 2 }}>
              {replay ? 'Escrita original' : 'Escrita ao vivo'} em <code>{gen?.colecao || 'pix.transacoes'}</code>
              {modoIndividual ? <> · <strong>1 insert = 1 PIX</strong>{gen?.workers ? `, ${gen.workers} em voo` : ''}</> : null}
              {' '}· TTL de {gen?.ttl_segundos ? (gen.ttl_segundos >= 60 ? `${Math.round(gen.ttl_segundos / 60)} min` : `${gen.ttl_segundos}s`) : '—'} em <code>ts</code>.
              {replay ? ' O Play reproduz a medição; o banco não é tocado.' : ' Contadores e latências abaixo são medidos nesta execução.'}
            </div>
          </div>
          <div style={{ display: 'flex', gap: 8 }}>
            {gen?.running || gen?.stopping
              ? <button className="btn btn-danger btn-sm" onClick={stopGen} disabled={gen?.stopping}
                  title={replay ? 'Interrompe a reprodução e volta ao início' : 'Fecha a carga e avança o watermark para reconciliar a última janela'}>
                  {gen?.stopping ? '◌ Fechando janelas…' : replay ? '■ Parar replay' : '■ Parar e reconciliar'}
                </button>
              : <button className="btn btn-primary btn-sm" onClick={iniciar} disabled={preparando || (replay && !manifest?.disponivel)}>
                {preparando ? '◌ Limpando rodada anterior…' : (replay ? '▶ Play' : `▶ Play · ${num(tpsSelecionado)} TPS por ${cenario?.default_duration_s ?? 30}s`)}
              </button>}
            <button className="btn btn-sm" onClick={resetExecucao} disabled={preparando}
              title={replay ? 'Volta ao início e limpa os painéis' : 'Para a sessão e limpa somente os dados PIX da PoV'}>↺ Reset</button>
          </div>
        </div>

        {avisoPlay && (
          <div className="str-alert" style={{ marginBottom: 10 }}>{avisoPlay}</div>
        )}

        {/* O evento precisa ser narrado enquanto acontece: uma eleição leva mais
            de um minuto, e sem estes números a tela fica só "esperando". O que
            convence não é a eleição, é a contagem de escritas rejeitadas ao lado
            das confirmadas — normalmente zero, porque o driver reabsorve. */}
        {!replay && gen?.failover && gen.failover.estado !== 'ocioso' && (
          <div className={`str-failover str-failover-${gen.failover.estado}`}>
            <div className="str-failover-head">
              <strong>
                {gen.failover.estado === 'em_curso' && '◌ Eleição de primary em curso'}
                {gen.failover.estado === 'concluido' && '✓ Failover concluído — cluster de volta em IDLE'}
                {gen.failover.estado === 'falhou' && '⚠ O Atlas recusou o teste de failover'}
              </strong>
              {gen.failover.duracao_s != null && <span>{gen.failover.duracao_s}s</span>}
            </div>
            <div className="str-failover-nums">
              <div>
                <span style={{ color: gen.failover.escritas_rejeitadas ? '#ff4f00' : '#00ED64' }}>
                  {num(gen.failover.escritas_rejeitadas)}
                </span>
                <small>escritas rejeitadas · o driver reabsorve com <code>retryWrites</code></small>
              </div>
              <div>
                <span style={{ color: '#00ED64' }}>{num(gen.failover.escritas_confirmadas)}</span>
                <small>escritas confirmadas desde o início da eleição</small>
              </div>
              <div>
                <span style={{ color: '#00ED64' }}>{num(gen.failover.eventos_apos_eleicao)}</span>
                <small>eventos entregues ao change stream no mesmo período</small>
              </div>
            </div>
            <div className="str-note" style={{ marginTop: 8 }}>
              {gen.failover.detalhe} O que fecha o argumento não é o cluster voltar: é a
              reconciliação abaixo fechar em <strong>contagem, valor e conteúdo de cada documento</strong> depois disto.
            </div>
          </div>
        )}

        {/* Injeção de falha: a evidência que o caminho feliz não dá. Só ao
            vivo — em replay não há o que derrubar, a execução já terminou. */}
        {!replay && (
          <div className="str-falhas">
            <span className="str-falhas-rotulo">Quebrar de propósito</span>
            <button className="btn btn-xs" onClick={derrubarConnector}
              disabled={falha === 'connector' || !gen?.running}
              title="Para o connector por 8 s no meio do fluxo. Ele volta pelo offset guardado e a reconciliação tem de fechar mesmo assim.">
              {falha === 'connector' ? '◌ connector fora…' : '⚡ Derrubar o Kafka Connector (8s)'}
            </button>
            <button className="btn btn-xs" onClick={injetarInvalido} disabled={falha === 'evento'}
              title="Grava uma transação com `valor` em texto. O ASP desvia para a DLQ e segue rodando.">
              {falha === 'evento' ? '◌ enviando…' : '☠ Injetar evento inválido → DLQ'}
            </button>
            <button className="btn btn-xs" onClick={injetarSchemaIncompativel} disabled={falha === 'schema'}
              title="Publica uma versão do evento com o campo obrigatório `valor` renomeado para `amount` — a mudança incompatível que um Schema Registry recusaria.">
              {falha === 'schema' ? '◌ publicando…' : '⇄ Publicar versão incompatível do schema'}
            </button>
            {/* A única falha que atinge o MongoDB. Fica por último de propósito:
                é a mais cara de repetir e a de maior efeito. */}
            <button className="btn btn-xs" onClick={forcarFailover}
              disabled={falha === 'failover' || !gen?.running || gen?.failover?.estado === 'em_curso'}
              title="Força uma eleição de primary no cluster de demonstração pela Atlas Admin API. A carga continua e é estendida para o evento caber na execução.">
              {falha === 'failover' ? '◌ solicitando eleição…' : '🔻 Forçar failover de primary'}
            </button>
            {falhaMsg && <span className="str-falhas-msg">{falhaMsg}</span>}
            {!gen?.running && (
              <span className="str-falhas-msg">derrubar o connector só faz sentido com o fluxo rodando</span>
            )}
          </div>
        )}

        {!replay && (
          <div style={{ display: 'flex', gap: 8, flexWrap: 'wrap', marginBottom: 12 }}>
            {cenario?.presets?.map((preset) => (
              <button key={preset.tps} className={`btn btn-sm ${tpsSelecionado === preset.tps ? 'btn-primary' : ''}`}
                onClick={() => { setTpsSelecionado(preset.tps); setModoSelecionado(preset.modo || cenario?.modo_escrita) }}
                disabled={preparando || gen?.running || gen?.stopping} title={preset.detalhe}>
                {preset.label} · {num(preset.tps)} TPS
              </button>
            ))}
          </div>
        )}
        <div className="str-gen-row">
          <div className="str-stats">
            <Stat label={replay ? 'TPS medido na gravação' : 'TPS medido'} value={gen?.tps_medido == null ? '—' : num(gen.tps_medido)}
              sub={replay ? `alvo gravado ${num(gen?.tps_alvo ?? manifest?.tps_alvo ?? 0)}` : `alvo ${num(gen?.tps_alvo || tpsSelecionado)}`}
              color={gen?.running ? '#00ED64' : undefined} />
            <Stat label="Inseridos" value={num(gen?.inseridos ?? 0)} sub={replay ? 'confirmados pelo Atlas na gravação' : 'confirmados pelo Atlas agora'} />
            <Stat label="Escrita no Atlas" value={fmtMs(gen?.ingestao_servidor?.p50)}
              color={gen?.ingestao_servidor?.p50 != null ? '#00ED64' : undefined}
              sub={modoIndividual ? 'p50 server-side · janela isolada' : 'p50 server-side (lote)'} />
            <Stat label="ACK do cliente" value={fmtMs(gen?.write_ack?.p50)}
              sub="p50 ponta a ponta, inclui rede" />
            <Stat label="Execução" value={gen?.run_id ? gen.run_id.slice(-6).toUpperCase() : '—'}
              sub="run_id para reconciliação" color={gen?.run_id ? '#00ED64' : undefined} />
            <Stat label="Escala de referência" value={`${num(cenario?.referencia_pix?.pico_sustentado_fatia_tps ?? 1000)} TPS`}
              sub={`${cenario?.referencia_pix?.premissa_participacao_pct ?? 10}% do pico sustentado BCB`} />
            <Stat label="Duração" value={`${gen?.duration_s ?? cenario?.default_duration_s ?? 30} s`}
              sub="stop automático + reconciliação" />
          </div>
        </div>
        {/* Entrega abaixo do alvo tem de ser explicada na hora em que aparece.
            "medido 64 · alvo 2.000" sem atribuição é lido como limite do
            Atlas; o limite costuma ser o round-trip da máquina que apresenta. */}
        {!replay && gen?.entrega?.estado === 'abaixo_do_alvo' && (
          <div className="str-alert" style={{ marginTop: 12 }}>
            <strong>
              Entrega em {Math.round((gen.entrega.fracao_do_alvo ?? 0) * 100)}% do alvo —
              {gen.entrega.limitador === 'rede_do_apresentador'
                ? ' limitada pela rede desta máquina'
                : ' limitada pelo processo gerador local'}.
            </strong>
            <div style={{ marginTop: 4, fontSize: 11.5, lineHeight: 1.5 }}>{gen.entrega.detalhe}</div>
          </div>
        )}

        {/* O número de destaque é o do servidor; a rede fica ao lado como
            contexto. Sem essa separação a plateia lê latência de rede como se
            fosse tempo de banco. */}
        {!replay && gen?.ingestao_servidor?.disponivel && (
          <div className="str-workload-note" style={{ marginTop: 12 }}>
            <strong>Onde estão os milissegundos:</strong> as escritas observadas pelo mongod levaram{' '}
            <strong>{fmtMs(gen.ingestao_servidor.p50)} (p50)</strong> e{' '}
            {fmtMs(gen.ingestao_servidor.p99)} (p99), sobre {num(gen.ingestao_servidor.comandos)}{' '}
            comandos no intervalo. O ACK de {fmtMs(gen?.write_ack?.p50)} inclui
            o round-trip da aplicação até o cluster
            {rede?.rtt_ms ? <> (RTT medido {fmtMs(rede.rtt_ms)})</> : null}.
            {modoIndividual
              ? <> Como a carga usa <strong>um insert por PIX</strong>, a amostra representa um PIX quando
                  esta PoV está isolada. <code>opLatencies</code> é cluster-wide e não filtra por <code>run_id</code>.</>
              : null}
            {' '}Os percentis vêm dos buckets do histograma do servidor e são aproximados por faixa.
          </div>
        )}
        {!replay && cenario?.referencia_pix && (
          <div className="str-workload-note" style={{ marginTop: 12 }}>
            <strong>Escala do PIX, por números públicos do BCB:</strong> o recorde de {num(cenario.referencia_pix.recorde_brasil_transacoes_dia)} PIX
            em {cenario.referencia_pix.recorde_brasil_data} equivale a {num(cenario.referencia_pix.media_brasil_tps)} TPS médios no Brasil,
            e o planejamento do BCB fala em {num(cenario.referencia_pix.pico_sustentado_brasil_tps)} TPS de pico sustentado.
            Os presets partem de <strong>{cenario.referencia_pix.premissa_participacao_pct}%</strong> desse pico
            ({num(cenario.referencia_pix.pico_sustentado_fatia_tps)} TPS) — premissa de apresentação, ajustável.
            É equivalência de carga, não certificação de capacidade ou sizing de produção.
          </div>
        )}

      </div>
    </>
  )
}
