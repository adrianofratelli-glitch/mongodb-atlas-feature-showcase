import React from 'react'

export function ImpactoBancario() {
  return (
    <>
      {/* Argumento de negócio: entra quando o cliente pergunta "e daí?".
          Aberto por padrão ele empurrava as três colunas para fora da dobra. */}
      <details className="card str-tech-details" aria-labelledby="str-bank-impact-title">
        <summary id="str-bank-impact-title">
          Um commit, três padrões — sem dual-write <span>impacto para uma plataforma bancária</span>
        </summary>
        <div className="str-capability-grid">
          <article className="str-capability str-capability-cs">
            <div className="str-capability-title"><span style={{ color: '#00ED64' }}>Consistência</span><strong>Uma fonte operacional</strong></div>
            <p>O evento nasce do dado já confirmado. A aplicação não precisa gravar MongoDB e publicar outro sistema na mesma requisição.</p>
          </article>
          <article className="str-capability str-capability-kafka">
            <div className="str-capability-title"><span style={{ color: '#00c2eb' }}>Integração</span><strong>Fan-out sem acoplamento</strong></div>
            <p>Kafka continua disponível para o ecossistema; o connector remove código de CDC da aplicação e preserva offsets e replay.</p>
          </article>
          <article className="str-capability str-capability-asp">
            <div className="str-capability-title"><span style={{ color: '#765cf8' }}>Operação</span><strong>Streaming em MQL gerenciado</strong></div>
            <p>Janela, estado, checkpoint, materialização e DLQ ficam no Atlas, reduzindo um plano de processamento separado para estes casos.</p>
          </article>
        </div>
        <div className="str-note" style={{ marginTop: 12 }}>
          A PoV prova integridade, retomada e latência deste ambiente. Ela não elimina idempotência em efeitos externos nem substitui
          sizing, HA, segurança e SLOs de produção.
        </div>
      </details>
    </>
  )
}
