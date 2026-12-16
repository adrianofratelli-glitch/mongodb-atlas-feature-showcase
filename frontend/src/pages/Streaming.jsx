import React, { useState } from 'react'
import { useSessaoStreaming } from './streaming/useSessaoStreaming'
import { Cenario } from './streaming/Cenario'
import { Gerador } from './streaming/Gerador'
import { ImpactoBancario } from './streaming/ImpactoBancario'
import { ColunaChangeStreams } from './streaming/ColunaChangeStreams'
import { ColunaKafka } from './streaming/ColunaKafka'
import { ColunaAsp } from './streaming/ColunaAsp'
import { Integridade } from './streaming/Integridade'
import { ReferenciaTecnica } from './streaming/ReferenciaTecnica'

export default function Streaming() {
  const [modo, setModo] = useState('live')
  // Cada origem tem seu ciclo de vida. Desmontar cancela requisições e feeds
  // antigos antes que uma resposta live possa sobrescrever dados do replay.
  return <SessaoStreaming key={modo} modo={modo} setModo={setModo} />
}

function SessaoStreaming({ modo, setModo }) {
  const s = useSessaoStreaming(modo, setModo)

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 20 }}>

      <Cenario s={s} />

      <Gerador s={s} />

      <ImpactoBancario />

      {/* As três colunas */}
      <div className="str-grid">

        <ColunaChangeStreams s={s} />

        <ColunaKafka s={s} />

        <ColunaAsp s={s} />
      </div>

      <Integridade s={s} />

      <ReferenciaTecnica />
    </div>
  )
}
