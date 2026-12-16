import React from 'react'

export function ReferenciaTecnica() {
  return (
    <>
      {/* A pergunta que vem depois de "funciona": o que sai do desenho atual.
          Um time que já tem Kafka não compra "mais um lugar onde o dado passa";
          compra a remoção de peças. A tabela é deliberadamente factual — o que
          cada caminho exige como componente — e não estima economia: o custo
          de cada instituição é dela, e um número inventado aqui seria o
          primeiro a ser desmontado na sala. */}
      <details className="card str-tech-details">
        <summary>O que sai do desenho <span>peças que deixam de existir</span></summary>
        <div className="str-note" style={{ marginBottom: 12 }}>
          Esta PoV não propõe trocar o Kafka de quem já o tem. O que ela mostra é onde o
          processamento pode acontecer <strong>sem uma esteira intermediária</strong>: os três caminhos
          consomem o mesmo <code>oplog</code>, e a escolha entre eles muda quantos componentes
          precisam existir, ser operados e ser reconciliados.
        </div>
        <div style={{ overflowX: 'auto' }}>
          <table className="lg-table">
            <thead>
              <tr>
                <th>Para reagir a uma escrita</th>
                <th>Componentes que precisam existir</th>
                <th>Quem opera</th>
                <th>Onde a reconciliação acontece</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td><strong>Change Streams</strong><br /><small>no próprio serviço</small></td>
                <td>Nenhum além do cluster e do seu serviço. O cursor retomável é o checkpoint.</td>
                <td>Quem já opera a aplicação</td>
                <td>No mesmo banco onde o dado foi escrito — sem cópia para conferir</td>
              </tr>
              <tr>
                <td><strong>Atlas Stream Processing</strong><br /><small>agregação em event time</small></td>
                <td>Um processor declarado. Sem cluster de processamento, sem job para empacotar e implantar.</td>
                <td>Gerenciado pelo Atlas</td>
                <td>No mesmo banco: o <code>$merge</code> devolve o resultado para uma coleção</td>
              </tr>
              <tr>
                <td><strong>Kafka Connector</strong><br /><small>quando o evento tem de sair</small></td>
                <td>Broker, Kafka Connect, o conector, o tópico e a política de retenção.</td>
                <td>Time de plataforma</td>
                <td>Entre dois sistemas, com offsets e um consumidor idempotente do outro lado</td>
              </tr>
            </tbody>
          </table>
        </div>
        <div className="str-note" style={{ marginTop: 12 }}>
          A leitura honesta: a terceira linha continua sendo a certa quando o evento precisa
          alimentar sistemas fora do Atlas — e é por isso que ela está na demo, funcionando.
          As duas primeiras existem para os casos em que a esteira foi construída apenas para
          levar o dado de um lugar do Atlas a outro. Essa é a peça que sai.
        </div>
      </details>

      {/* Referência técnica sob demanda: mantém a narrativa principal compacta. */}
      <details className="card str-tech-details">
        <summary>Qual usar, e quando <span>comparar capacidades</span></summary>
        <div style={{ overflowX: 'auto' }}>
          <table className="lg-table">
            <thead>
              <tr>
                <th></th><th>Pergunta que responde</th><th>Onde roda</th><th>Linguagem</th>
                <th>Estado e janela</th><th>Resiliência</th>
              </tr>
            </thead>
            <tbody>
              <tr>
                <td><strong style={{ color: '#00ED64' }}>Change Streams</strong></td>
                <td>Como reagir a isso na aplicação?</td>
                <td>Dentro do seu processo</td>
                <td>Pipeline de agregação no cursor</td>
                <td>Sem estado</td>
                <td>Resume token persistido pela aplicação</td>
              </tr>
              <tr>
                <td><strong style={{ color: '#00c2eb' }}>Kafka Connector</strong></td>
                <td>Como levar o evento ao barramento?</td>
                <td>Kafka Connect</td>
                <td>Config de connector</td>
                <td>Sem estado</td>
                <td>Offsets do Connect + consumer group</td>
              </tr>
              <tr>
                <td><strong style={{ color: '#765cf8' }}>Atlas Stream Processing</strong></td>
                <td>Como processar o fluxo com janela e estado?</td>
                <td>Serviço gerenciado no Atlas</td>
                <td>Aggregation pipeline</td>
                <td>Janelas tumbling / hopping</td>
                <td>Checkpoint demonstrável + DLQ auditável</td>
              </tr>
            </tbody>
          </table>
        </div>
      </details>

      <details className="card str-tech-details">
        <summary>Checklist de produção PIX <span>o que a PoV prova e o que ainda é decisão</span></summary>
        <div style={{ overflowX: 'auto' }}>
          <table className="lg-table">
            <thead><tr><th>Preocupação</th><th>Evidência nesta PoV</th><th>Decisão de produção</th></tr></thead>
            <tbody>
              <tr><td>Perda e duplicidade</td><td>Reconciliação, resume/offset/checkpoint e chave idempotente</td><td>SLO, retenção do oplog, política de replay e deduplicação durável</td></tr>
              <tr><td>Ordenação</td><td>Ordem observada por cursor/partição</td><td>Chave Kafka e escopo exigido: conta, cliente, endToEndId ou agregado</td></tr>
              <tr><td>Backpressure</td><td>Lag, percentis, backlog e estado da task</td><td>Limites, autoscaling, alertas e teste de carga representativo</td></tr>
              <tr><td>Contrato</td><td>Validação ASP e DLQ por motivo</td><td>Schema versionado, compatibilidade e ownership entre squads</td></tr>
              <tr><td>Segurança</td><td>Credenciais fora do frontend e mutações protegidas</td><td>TLS/SASL, ACL/RBAC, PrivateLink, rotação e segregação de ambientes</td></tr>
              <tr><td>Continuidade</td><td>Restart controlado e retomada demonstrável</td><td>RTO/RPO, HA do Kafka/Connect, DR regional e runbooks testados</td></tr>
            </tbody>
          </table>
        </div>
      </details>
    </>
  )
}
