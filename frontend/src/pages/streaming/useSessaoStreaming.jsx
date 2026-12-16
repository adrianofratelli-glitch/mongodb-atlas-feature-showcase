import React, { useCallback, useEffect, useRef, useState } from 'react'
import { useApi } from '../../hooks/useApi'
import { useIntervaloVisivel } from '../../hooks/usePolling'
import { useSse, push } from './comum'

// Estado e handlers da sessão de streaming, sem mudança: as seções da tela leem daqui.
export function useSessaoStreaming(modo, setModo) {
  const { call } = useApi()

  // Ao vivo e o modo principal para a conversa com o time PIX. O replay real
  // permanece como fallback operacional caso Kafka/ASP/rede nao estejam prontos.
  // Os cursores live so existem durante uma sessao iniciada nesta tela: isso
  // evita repetir a regressao em que tres cursores + polling ficaram pressionando
  // uma M20 com o gerador parado.
  const replay = modo === 'replay'
  const base = replay ? '/replay' : ''
  const [sessaoLive, setSessaoLive] = useState(false)
  const [preparando, setPreparando] = useState(false)
  // Trava síncrona do Play: dois cliques no mesmo instante chegam antes do
  // re-render de `preparando` e disparavam dois /reset concorrentes.
  const iniciandoRef = useRef(false)
  // Por que o Play não começou. Um botão que não faz nada é o pior desfecho
  // possível numa apresentação.
  const [avisoPlay, setAvisoPlay] = useState('')
  const [manifest, setManifest] = useState(null)

  useEffect(() => {
    // Responde 200 com `disponivel: false` quando não há gravação — nesse caso
    // a aba avisa em vez de mostrar painéis vazios sem explicação.
    call('/replay/manifest').then((d) => d && setManifest(d))
  }, [call])

  // ── Cenário PIX conceitual ────────────────────────────────────────────────
  const [cenario, setCenario] = useState(null)
  const [rede, setRede] = useState(null)
  const [tpsSelecionado, setTpsSelecionado] = useState(8_000)
  // O preset carrega o modo junto: o patamar de headroom só é alcançável em
  // lote, e escolhê-lo sem trocar o modo mostraria "alvo 12.000, medido 2.000".
  const [modoSelecionado, setModoSelecionado] = useState(null)
  useEffect(() => {
    call(`${base}/streaming/cenario`).then((d) => {
      if (!d) return
      setCenario(d)
      if (!replay && d.default_tps) setTpsSelecionado(d.default_tps)
      if (!replay && d.modo_escrita) setModoSelecionado(d.modo_escrita)
    })
    call(`${base}/streaming/rede`).then((d) => d && setRede(d))
  }, [call, base, replay])

  // ── Relógio da reprodução ────────────────────────────────────────────────
  const [gen, setGen] = useState(null)
  // Injeção de falha: qual está em curso e o que dizer sobre a última.
  const [falha, setFalha] = useState(null)
  const [falhaMsg, setFalhaMsg] = useState('')
  const genRequestSeq = useRef(0)
  const activeRunRef = useRef(null)

  const refreshGen = useCallback(async () => {
    const seq = ++genRequestSeq.current
    const data = await call(`${base}/streaming/generator/status`)
    if (data && seq === genRequestSeq.current) {
      activeRunRef.current = data.run_id || null
      setGen(data)
    }
  }, [call, base])

  useEffect(() => { refreshGen() }, [refreshGen])
  // Sem sessao live, nada consulta a collection remotamente em loop.
  useIntervaloVisivel(refreshGen, 1000, Boolean(gen?.running) || Boolean(gen?.stopping) || sessaoLive || replay)

  const iniciar = useCallback(async () => {
    if (replay) {
      await call('/replay/play', { method: 'POST' })
      refreshGen()
      return
    }
    if (iniciandoRef.current) return
    iniciandoRef.current = true
    setPreparando(true)
    try {
      // Toda rodada começa isolada. Sem isto, documentos/janelas e o run_id da
      // rodada anterior podiam aparecer durante o novo Play e a reconciliação
      // comparava snapshots de duas execuções diferentes.
      // Reset que falha aborta o Play. Sem mensagem, o botão parece morto no
      // meio da apresentação — o operador clica de novo e nada acontece.
      setAvisoPlay('')
      const reset = await call('/streaming/reset', { method: 'POST', timeoutMs: 220_000 })
      if (!reset?.reset) {
        setAvisoPlay(
          'A limpeza da rodada anterior não concluiu, então o Play foi cancelado para não misturar '
          + 'duas execuções. Clique em ↺ Reset e tente o Play de novo.',
        )
        return
      }
      window.dispatchEvent(new Event('preflight-refresh'))
      genRequestSeq.current += 1 // invalida um /status antigo ainda em voo
      activeRunRef.current = null
      setGen(null)
      setCsEvents([]); setCsMetrics(null)
      setCsState({ eventos: 0, recuperados: 0, token: null, fase: 'ativo' })
      setKafkaMsgs([]); setKafkaMetrics(null)
      setJanelas([]); setDlq([]); setAspMetrics(null)
      setReconciliacao(null)

      // Abre CS/Kafka/ASP antes da primeira escrita para nenhum evento nascer
      // fora da observação. `preparando` impede o efeito de fechamento de usar
      // a reconciliação antiga durante esta espera.
      setSessaoLive(true)
      await new Promise((resolve) => setTimeout(resolve, 800))
      const started = await call('/streaming/generator/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          tps: tpsSelecionado,
          duration_s: cenario?.default_duration_s ?? 30,
          ...(modoSelecionado ? { modo: modoSelecionado } : {}),
        }),
      })
      if (!started?.run_id) {
        setSessaoLive(false)
        return
      }
      genRequestSeq.current += 1
      activeRunRef.current = started.run_id
      // Mesclar, não substituir: a resposta do start traz só a identificação da
      // execução, e trocar o objeto inteiro por ela apagava TTL, write_ack e o
      // diagnóstico de entrega até o próximo /status. Na tela isso aparecia como
      // "TTL de —" e um alerta falso de backend desatualizado logo após o Play.
      setGen((prev) => ({ ...(prev || {}), ...started }))
      refreshGen()
    } finally {
      iniciandoRef.current = false
      setPreparando(false)
    }
  }, [call, cenario?.default_duration_s, refreshGen, replay, tpsSelecionado, modoSelecionado])

  const stopGen = async () => {
    await call(replay ? '/replay/stop' : '/streaming/generator/stop', { method: 'POST' })
    refreshGen()
  }

  const derrubarConnector = async () => {
    setFalha('connector'); setFalhaMsg('')
    const d = await call('/streaming/falha/connector', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ segundos: 8 }), timeoutMs: 60_000,
    })
    setFalha(null)
    setFalhaMsg(d?.derrubado
      ? `connector fora por ${d.segundos}s e retomado pelo offset — confira a reconciliação fechar`
      : (d?.detalhe || 'não foi possível derrubar o connector'))
  }

  const forcarFailover = async () => {
    setFalha('failover'); setFalhaMsg('')
    const d = await call('/streaming/falha/failover', { method: 'POST', timeoutMs: 60_000 })
    setFalha(null)
    setFalhaMsg(d?.disparado
      ? `eleição solicitada ao Atlas — a carga foi estendida em ${d.extensao_s}s para o evento caber na execução`
      : 'não foi possível iniciar o teste de failover (veja o aviso da API)')
  }

  const injetarSchemaIncompativel = async () => {
    setFalha('schema'); setFalhaMsg('')
    const d = await call('/streaming/falha/schema-incompativel', { method: 'POST' })
    setFalha(null)
    setFalhaMsg(d?.injetado
      ? `versão incompatível publicada (${d.mudanca}) — deve aparecer na DLQ com o motivo`
      : 'não foi possível publicar a versão incompatível')
  }

  const injetarInvalido = async () => {
    setFalha('evento'); setFalhaMsg('')
    const d = await call('/streaming/falha/evento-invalido', { method: 'POST' })
    setFalha(null)
    setFalhaMsg(d?.injetado
      ? `evento inválido gravado (${d.endToEndId.slice(0, 10)}…) — deve aparecer na DLQ da coluna 3`
      : 'não foi possível injetar o evento')
  }

  // Reset: volta o relógio ao início E limpa os painéis. O /replay/stop já zera
  // a posição no backend, mas os feeds/métricas vivem no estado desta tela e só
  // seriam limpos pelo evento `reset` do SSE, que depende de o laço da gravação
  // dar a volta. Sem isto, parar deixa a tela congelada no meio da execução.
  const resetExecucao = async () => {
    await call(replay ? '/replay/stop' : '/streaming/reset', { method: 'POST', timeoutMs: 220_000 })
    setCsEvents([]); setCsMetrics(null)
    setCsState({ eventos: 0, recuperados: 0, token: null, fase: 'ativo' })
    setKafkaMsgs([]); setKafkaMetrics(null)
    setJanelas([]); setDlq([]); setAspMetrics(null)
    setReconciliacao(null)
    activeRunRef.current = null
    if (!replay) setSessaoLive(false)
    refreshGen()
  }

  // ── Coluna 1 — Change Streams ────────────────────────────────────────────
  const [csEvents, setCsEvents] = useState([])
  const [csState, setCsState] = useState({ eventos: 0, recuperados: 0, token: null, fase: 'ativo' })
  const [csMetrics, setCsMetrics] = useState(null)

  const observar = replay ? Boolean(manifest?.disponivel) : sessaoLive
  const csConnected = useSse(`${base}/streaming/changestream`, (msg) => {
    if (msg.type === 'evento') {
      setCsEvents((prev) => push(prev, msg))
    } else if (msg.type === 'metricas') {
      setCsMetrics(msg)
      setCsState((s) => ({ ...s, eventos: msg.eventos, recuperados: msg.recuperados, token: msg.token }))
    } else if (msg.type === 'derrubado') {
      setCsState((s) => ({ ...s, fase: 'derrubado', token: msg.token }))
    } else if (msg.type === 'aberto') {
      setCsState((s) => ({ ...s, fase: msg.retomado ? 'retomado' : 'ativo', token: msg.token }))
    } else if (msg.type === 'hello') {
      setCsState((s) => ({ ...s, eventos: msg.eventos ?? 0, recuperados: msg.recuperados ?? 0, token: msg.token }))
    } else if (msg.type === 'reset') {
      setCsEvents([]); setCsMetrics(null)
      setCsState({ eventos: 0, recuperados: 0, token: null, fase: 'ativo' })
    }
  }, observar)

  const dropResume = async () => { await call('/streaming/changestream/drop-resume', { method: 'POST' }) }

  // ── Coluna 2 — Kafka Connector ───────────────────────────────────────────
  const [kafkaMsgs, setKafkaMsgs] = useState([])
  const [kafkaMetrics, setKafkaMetrics] = useState(null)
  const [kafkaStatus, setKafkaStatus] = useState(null)

  useSse(`${base}/streaming/kafka`, (msg) => {
    if (msg.type === 'mensagem') setKafkaMsgs((prev) => push(prev, msg))
    else if (msg.type === 'metricas') setKafkaMetrics(msg)
    else if (msg.type === 'reset') { setKafkaMsgs([]); setKafkaMetrics(null) }
  }, observar)

  // Snapshot gravado: só muda com o relógio andando. Uma carga inicial para o
  // painel não nascer vazio, e poll apenas durante a reprodução.
  const lerKafkaStatus = useCallback(async () => {
    const d = await call(`${base}/streaming/kafka/status`)
    if (d) setKafkaStatus(d)
  }, [call, base])
  useEffect(() => { lerKafkaStatus() }, [lerKafkaStatus])
  useIntervaloVisivel(lerKafkaStatus, 4000, observar)

  const connectorState = kafkaStatus?.connector?.estado
  const kafkaOk = connectorState === 'RUNNING'
  const kafkaQuebrado = ['FAILED', 'DEGRADADO', 'SEM_TASK'].includes(connectorState)
  const reiniciarKafka = async () => {
    await call('/streaming/kafka/restart', { method: 'POST' })
    const d = await call(`${base}/streaming/kafka/status`)
    if (d) setKafkaStatus(d)
  }
  const reiniciarConsumidorKafka = async () => {
    await call('/streaming/kafka/consumer/restart', { method: 'POST' })
  }

  // ── Coluna 3 — Atlas Stream Processing ───────────────────────────────────
  const [janelas, setJanelas] = useState([])
  const [dlq, setDlq] = useState([])
  const [aspMetrics, setAspMetrics] = useState(null)
  const [aspStatus, setAspStatus] = useState(null)

  useSse(`${base}/streaming/asp`, (msg) => {
    if (msg.type === 'janela') { setJanelas((prev) => push(prev, msg)); setAspMetrics(msg) }
    else if (msg.type === 'dlq') setDlq((prev) => push(prev, msg))
    else if (msg.type === 'reset') { setJanelas([]); setDlq([]); setAspMetrics(null) }
  }, observar)

  const lerAspStatus = useCallback(async () => {
    const d = await call(`${base}/streaming/asp/status`)
    if (d) setAspStatus(d)
  }, [call, base])
  useEffect(() => { lerAspStatus() }, [lerAspStatus])
  useIntervaloVisivel(lerAspStatus, 5000, observar)

  // Contrato do evento: estático durante a sessão, então uma leitura só.
  const [contrato, setContrato] = useState(null)
  useEffect(() => { call('/streaming/contrato').then((d) => d && setContrato(d)) }, [call])

  // ── Evidências de confiabilidade ─────────────────────────────────────────
  const [oplog, setOplog] = useState(null)
  const [leitura, setLeitura] = useState(null)
  const [dlqResumo, setDlqResumo] = useState(null)
  const [reconciliacao, setReconciliacao] = useState(null)
  // Custo da execução no cluster. Poll lento e de propósito: as métricas de
  // processo do Atlas são publicadas com um a dois minutos de atraso, então
  // consultar a cada segundo só repetiria a mesma resposta — e o painel
  // continua atualizando depois do run, que é quando o número finalmente chega.
  const [folga, setFolga] = useState(null)
  useIntervaloVisivel(useCallback(async () => {
    if (replay) return
    const d = await call(`${base}/streaming/folga`)
    if (d) setFolga(d)
  }, [call, base, replay]), 15000, !replay && Boolean(gen?.run_id))
  useIntervaloVisivel(useCallback(async () => {
    const [o, l, d] = await Promise.all([
      call(`${base}/streaming/oplog`), call(`${base}/streaming/leitura`), call(`${base}/streaming/asp/dlq/resumo`),
    ])
    if (o) setOplog(o)
    if (l) setLeitura(l)
    if (d) setDlqResumo(d)
  }, [call, base]), 4000, observar)

  // Reconciliação só enquanto a reprodução anda. O relógio repete a gravação
  // com o mesmo run_id; portanto, mesmo depois de chegar a "reconciliado", o
  // poll precisa continuar enquanto estiver rodando para voltar ao snapshot
  // inicial no próximo ciclo. Parado, o resultado não muda e não é consultado.
  useEffect(() => {
    if (!gen?.run_id) { setReconciliacao(null); return }
    const runId = gen.run_id
    let cancelado = false
    call(`${base}/streaming/reconciliacao?run_id=${encodeURIComponent(runId)}`)
      .then((d) => {
        if (!cancelado && d?.run_id === runId && activeRunRef.current === runId) setReconciliacao(d)
      })
    return () => { cancelado = true }
  }, [gen?.run_id, call, base])
  useIntervaloVisivel(useCallback(async () => {
    const runId = gen?.run_id
    if (!runId) return
    const d = await call(`${base}/streaming/reconciliacao?run_id=${encodeURIComponent(runId)}`)
    if (d?.run_id === runId && activeRunRef.current === runId) setReconciliacao(d)
  }, [call, base, gen?.run_id]), 5000, Boolean(gen?.run_id) && observar)

  // Assim que uma execucao finita estiver reconciliada, fecha os tres cursores
  // e todos os polls Atlas-facing. Os numeros permanecem congelados na tela.
  useEffect(() => {
    if (!replay && !preparando && !gen?.running && !gen?.stopping && reconciliacao?.final === 'reconciliado') setSessaoLive(false)
  }, [gen?.running, gen?.stopping, preparando, reconciliacao?.final, replay])

  const aspOk = aspStatus?.estado === 'configurado'
  // "individual" = 1 insert por PIX. Muda o significado do número de latência
  // na tela, então precisa ser visível, não implícito.
  const modoIndividual = !replay && (gen?.modo ?? cenario?.modo_escrita) === 'individual'
  const csPendentes = reconciliacao?.change_streams?.pendentes
  const kafkaPendentes = reconciliacao?.kafka?.pendentes
  const aspPendentes = reconciliacao?.asp?.pendentes

  // Tamanho da janela lido das bordas da própria janela ($meta stream.window),
  // não fixado no código: gravações antigas podem ter outra configuração.
  // Deixar o número escrito na tela faria a legenda mentir. Sem janela ainda,
  // cai no valor configurado hoje.
  const janelaSegundos = (() => {
    const j = janelas[0]
    if (j?.window_start && j?.window_end) {
      const dt = (new Date(`${String(j.window_end).replace(' ', 'T')}Z`)
        - new Date(`${String(j.window_start).replace(' ', 'T')}Z`)) / 1000
      if (Number.isFinite(dt) && dt > 0) return Math.round(dt)
    }
    return 5
  })()

  const injectInvalid = async (quantidade = 1) => {
    await call(`/streaming/asp/inject-invalid?quantidade=${quantidade}`, { method: 'POST' })
  }
  const reprocessarDlq = async () => {
    const r = await call('/streaming/asp/dlq/reprocessar?limite=1000', { method: 'POST', timeoutMs: 120_000 })
    if (r) { const d = await call(`${base}/streaming/asp/dlq/resumo`); if (d) setDlqResumo(d) }
  }
  const reiniciarAspCheckpoint = async () => {
    await call('/streaming/asp/restart-checkpoint', { method: 'POST', timeoutMs: 90_000 })
  }



  return {
    modo,
    setModo,
    call,
    replay,
    base,
    sessaoLive,
    setSessaoLive,
    preparando,
    setPreparando,
    iniciandoRef,
    avisoPlay,
    setAvisoPlay,
    manifest,
    setManifest,
    cenario,
    setCenario,
    rede,
    setRede,
    tpsSelecionado,
    setTpsSelecionado,
    modoSelecionado,
    setModoSelecionado,
    gen,
    setGen,
    falha,
    setFalha,
    falhaMsg,
    setFalhaMsg,
    genRequestSeq,
    activeRunRef,
    refreshGen,
    iniciar,
    stopGen,
    derrubarConnector,
    forcarFailover,
    injetarSchemaIncompativel,
    injetarInvalido,
    resetExecucao,
    csEvents,
    setCsEvents,
    csState,
    setCsState,
    csMetrics,
    setCsMetrics,
    observar,
    csConnected,
    dropResume,
    kafkaMsgs,
    setKafkaMsgs,
    kafkaMetrics,
    setKafkaMetrics,
    kafkaStatus,
    setKafkaStatus,
    lerKafkaStatus,
    connectorState,
    kafkaOk,
    kafkaQuebrado,
    reiniciarKafka,
    reiniciarConsumidorKafka,
    janelas,
    setJanelas,
    dlq,
    setDlq,
    aspMetrics,
    setAspMetrics,
    aspStatus,
    setAspStatus,
    lerAspStatus,
    contrato,
    setContrato,
    oplog,
    setOplog,
    leitura,
    setLeitura,
    dlqResumo,
    setDlqResumo,
    reconciliacao,
    setReconciliacao,
    folga,
    setFolga,
    aspOk,
    modoIndividual,
    csPendentes,
    kafkaPendentes,
    aspPendentes,
    janelaSegundos,
    injectInvalid,
    reprocessarDlq,
    reiniciarAspCheckpoint,
  }
}
