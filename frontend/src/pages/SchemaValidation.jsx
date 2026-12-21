import React, { useState, useEffect, useRef } from 'react'
import { Light as SyntaxHighlighter } from 'react-syntax-highlighter'
import js from 'react-syntax-highlighter/dist/esm/languages/hljs/javascript'
import { atomOneDark } from 'react-syntax-highlighter/dist/esm/styles/hljs'
import { useApi } from '../hooks/useApi'
import Limites from '../components/Limites'

SyntaxHighlighter.registerLanguage('javascript', js)

const SCHEMA_CODE = `db.runCommand({
  collMod: "schema_demo",
  validator: {
    $jsonSchema: {
      bsonType: "object",
      required: ["nome", "preco", "categoria", "em_estoque"],
      properties: {
        nome:       { bsonType: "string",  minLength: 2 },
        preco:      { bsonType: "number",  minimum: 0 },
        categoria:  { bsonType: "string",  // mesmas categorias do dataset
          enum: ["Eletrônicos","Moda","Casa","Esportes","Livros","Brinquedos"] },
        em_estoque: { bsonType: "bool" },
        sku:        { bsonType: "string",  pattern: "^[A-Z]{2}-[0-9]{4}$" }
      }
    }
  },
  validationLevel: "strict",
  validationAction: "error"  // rejeita na camada do banco
})`

const CONSTRAINT_CODE = `db.runCommand({
  collMod: "schema_demo",
  prepareConstraintValidationLevel: true
})

db.runCommand({
  collMod: "schema_demo",
  validationLevel: "constraint",
  validationAction: "error"
})`

const INVALID_SCENARIOS = [
  { key: 'preco_negativo',     label: 'Preço negativo',           desc: 'preco: -50 → viola minimum: 0' },
  { key: 'categoria_invalida', label: 'Categoria inválida',       desc: 'categoria: "Outro" → viola enum' },
  { key: 'campo_faltando',     label: 'Campo obrigatório ausente', desc: 'sem em_estoque → viola required' },
  { key: 'sku_formato_errado', label: 'SKU com formato errado',   desc: 'sku: "abc123" → viola pattern' },
]

const STEP_STATUS = {
  idle:      { color: 'var(--text-secondary)', bg: 'var(--bg-subtle)' },
  active:    { color: '#00c2eb',           bg: 'rgba(6,182,212,.08)' },
  done:      { color: 'var(--accent)', bg: 'rgba(0,237,100,.08)' },
}

function StepBadge({ n, status }) {
  const s = STEP_STATUS[status] || STEP_STATUS.idle
  return (
    <div style={{ width: 28, height: 28, borderRadius: '50%', background: s.bg, border: `2px solid ${s.color}`, display: 'flex', alignItems: 'center', justifyContent: 'center', fontWeight: 700, fontSize: 13, color: s.color, flexShrink: 0 }}>
      {status === 'done' ? '✓' : n}
    </div>
  )
}

export default function SchemaValidation() {
  const { call, loading } = useApi()
  const [status, setStatus]         = useState(null)
  const [step, setStep]             = useState(0)  // 0=not started, 1,2,3,4=done
  const [stepResults, setStepResults] = useState({})
  const [activeScenario, setActiveScenario] = useState(null)
  const [docs, setDocs]             = useState(null)
  const [runningStep, setRunningStep] = useState(null)
  // Trava síncrona: dois cliques no mesmo instante chegam antes do re-render de
  // `loading` e repetiam o passo (o duplo clique em "Inserir" gravava 10, não 5).
  const passoEmCursoRef = useRef(false)

  const fetchStatus = async () => {
    const d = await call('/schema/status')
    if (d) {
      setStatus(d)
      setStep(previous => d.constraint_active ? 6 : d.schema_active ? Math.max(previous, 3) : d.document_count > 0 ? 2 : d.collection_exists ? 1 : 0)
    }
    return d
  }

  useEffect(() => { fetchStatus(); fetchDocs() }, [])

  const fetchDocs = async () => {
    const d = await call('/schema/documents')
    if (d) setDocs(d)
  }

  const runStep = async (n, fn) => {
    if (passoEmCursoRef.current) return
    passoEmCursoRef.current = true
    setRunningStep(n)
    try {
      const result = await fn()
      if (result) {
        setStepResults(r => ({ ...r, [n]: result }))
        setStep(n)
        await fetchStatus()
        await fetchDocs()
      }
    } finally {
      passoEmCursoRef.current = false
      setRunningStep(null)
    }
  }

  const reset = async () => {
    const result = await call('/schema/reset', { method: 'DELETE' })
    if (!result) return
    setStep(0); setStepResults({}); setDocs(null); setActiveScenario(null)
    await fetchStatus()
  }

  const STEPS = [
    {
      n: 1, title: 'Criar coleção sem schema',
      desc: 'Cria a coleção schema_demo sem nenhuma validação ativa — o comportamento padrão de qualquer coleção.',
      action: 'Criar Coleção',
      fn: () => call('/schema/step1-create-collection', { method: 'POST' }),
    },
    {
      n: 2, title: 'Inserir documentos inválidos (sem schema)',
      desc: 'Insere 5 documentos — incluindo preço negativo, categoria inválida, campo faltando e SKU errado. SEM schema, todos são aceitos.',
      action: 'Inserir Documentos Inválidos',
      fn: () => call('/schema/step2-insert-without-schema', { method: 'POST' }),
    },
    {
      n: 3, title: 'Ativar Schema Validation',
      desc: 'Aplica a regra $jsonSchema na coleção existente via collMod. Os documentos inválidos já inseridos permanecem, mas novas inserções inválidas serão bloqueadas.',
      action: 'Ativar Schema',
      fn: () => call('/schema/step3-activate-schema', { method: 'POST' }),
    },
    {
      n: 4, title: 'Tentar garantir todos os documentos com constraint',
      desc: 'O MongoDB confere a coleção inteira. Os documentos antigos inválidos fazem a promoção falhar.',
      action: 'Tentar constraint',
      fn: () => call('/schema/step4-try-constraint', { method: 'POST' }),
    },
    {
      n: 5, title: 'Corrigir os documentos antigos',
      desc: 'Corrige os quatro exemplos inválidos e remove a marcação da demo; as regras do schema continuam ativas.',
      action: 'Corrigir legado',
      fn: () => call('/schema/step5-repair-legacy', { method: 'POST' }),
    },
    {
      n: 6, title: 'Ativar constraint',
      desc: 'Com todos os documentos válidos, tenta novamente. A coleção passa a garantir que nenhum documento fique fora do contrato.',
      action: 'Ativar constraint',
      fn: () => call('/schema/step4-try-constraint', { method: 'POST' }),
    },
  ]

  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 24 }}>
      <div className="banner banner-info">
        <span>ℹ️</span>
        <div>
          <strong>JSON Schema aplicado pelo banco</strong> — enum, regex, ranges e campos obrigatórios. A etapa nova mostra a diferença entre rejeitar escritas inválidas e garantir que toda a coleção, inclusive os dados antigos, esteja válida.
        </div>
      </div>

      {/* Uma linha, porque o apresentador narra. O argumento é *quem escreve*:
          validar na aplicação vale enquanto ela for a única a gravar, e em base
          com alguns anos ela nunca é. */}
      <div className="banner banner-info">
        <span>🧩</span>
        <div style={{ fontSize: 13 }}>
          Validar na aplicação vale enquanto ela for a única a escrever. Job de carga, ETL, script
          pelo shell e serviço legado não passam por ela — <strong>pelo validador do banco, sim.</strong>
        </div>
      </div>

      <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', flexWrap: 'wrap', gap: 8 }}>
        {status && (
          <div style={{ display: 'flex', flexWrap: 'wrap', gap: 8 }}>
            <span className={`badge ${status.constraint_active ? 'badge-green' : status.schema_active ? 'badge-blue' : 'badge-gray'}`}>
              Validação: {status.constraint_active ? 'CONSTRAINT' : status.schema_active ? 'STRICT' : 'inativa'}
            </span>
            <span className="badge badge-blue">{status.document_count} documentos</span>
            {status.schema_active && <span className="badge" style={{ color: status.legacy_invalid_count ? '#ff6960' : 'var(--accent)' }}>{status.legacy_invalid_count} legado(s) inválido(s)</span>}
          </div>
        )}
        <button className="btn btn-sm btn-danger" onClick={reset} disabled={loading}>↺ Resetar demo</button>
      </div>

      {/* Steps 1-3 */}
      <div style={{ display: 'flex', flexDirection: 'column', gap: 12 }}>
        {STEPS.map(s => {
          const stepStatus = step >= s.n ? 'done' : step === s.n - 1 ? 'active' : 'idle'
          const res = stepResults[s.n]
          return (
            <div key={s.n} className="card" style={{ borderColor: stepStatus === 'done' ? 'rgba(0,237,100,.3)' : stepStatus === 'active' ? '#00c2eb' : 'var(--border-subtle)' }}>
              <div style={{ display: 'flex', gap: 12, alignItems: 'flex-start' }}>
                <StepBadge n={s.n} status={stepStatus} />
                <div style={{ flex: 1 }}>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 6 }}>
                    <strong style={{ fontSize: 14 }}>{s.title}</strong>
                    {step < s.n && (
                      <button className="btn btn-sm btn-primary" onClick={() => runStep(s.n, s.fn)} disabled={loading || step < s.n - 1}>
                        {runningStep === s.n ? <><span className="spinner" /> Executando…</> : s.action}
                      </button>
                    )}
                  </div>
                  <p style={{ color: 'var(--text-secondary)', fontSize: 13 }}>{s.desc}</p>
                  {res && (
                    <div style={{ marginTop: 10, padding: '8px 12px', background: 'var(--bg-subtle)', borderRadius: 6, fontSize: 13 }}>
                      {s.n === 2 && <><strong>{res.inserted}</strong> documentos inseridos. <span style={{ color: 'var(--text-secondary)' }}>{res.message}</span></>}
                      {s.n === 3 && <span style={{ color: 'var(--accent)' }}>{res.message} <strong>{res.note}</strong></span>}
                      {s.n === 1 && <span style={{ color: 'var(--accent)' }}>{res.message}</span>}
                      {s.n === 4 && <span style={{ color: res.status === 'bloqueado_por_legado' ? '#ff6960' : 'var(--accent)' }}>{res.status === 'bloqueado_por_legado' ? `Promoção bloqueada: ${res.legacy_invalid_count} documentos antigos ainda violam as regras.` : 'Constraint ativo: todos os documentos atendem ao schema.'}</span>}
                      {s.n === 5 && <span style={{ color: 'var(--accent)' }}>{res.corrigidos} documento(s) corrigido(s); {res.restantes} pendente(s).</span>}
                      {s.n === 6 && <span style={{ color: res.status === 'constraint_ativo' ? 'var(--accent)' : '#ff6960' }}>{res.status === 'constraint_ativo' ? 'Constraint ativo. A coleção inteira está sujeita ao contrato.' : `A promoção continua bloqueada: ${res.legacy_invalid_count} documento(s) ainda violam as regras.`}</span>}
                    </div>
                  )}
                </div>
              </div>
            </div>
          )
        })}
      </div>

      {/* Step 4 — só aparece após step 3 */}
      {step >= 3 && (
        <div className="card" style={{ borderColor: '#00c2eb', borderWidth: 2 }}>
          <div style={{ display: 'flex', gap: 12, alignItems: 'flex-start' }}>
            <StepBadge n={4} status={step >= 4 ? 'done' : 'active'} />
            <div style={{ flex: 1 }}>
              <strong style={{ fontSize: 14 }}>Tentar inserir o mesmo documento inválido (com schema ativo)</strong>
              <p style={{ color: 'var(--text-secondary)', fontSize: 13, margin: '6px 0 12px' }}>
                Agora com o schema ativo, os mesmos documentos são <strong>rejeitados pelo banco</strong> — sem nenhuma mudança no código da aplicação.
              </p>

              <div style={{ display: 'flex', gap: 10, flexWrap: 'wrap', marginBottom: 12 }}>
                {INVALID_SCENARIOS.map(sc => (
                  <button key={sc.key} disabled={loading}
                    className="tag"
                    style={activeScenario === sc.key ? { borderColor: '#ff6960', color: '#ff6960', background: 'rgba(255,105,96,.08)' } : {}}
                    onClick={async () => {
                      setActiveScenario(sc.key)
                      const d = await call(`/schema/step4-insert-invalid?scenario=${sc.key}`, { method: 'POST' })
                      if (d) { setStepResults(r => ({ ...r, 4: { ...d, scenario: sc } })); setStep(4) }
                    }}>
                    {sc.label}
                  </button>
                ))}
              </div>

              {stepResults[4] && (
                <div style={{ padding: '12px 14px', background: 'rgba(255,105,96,.08)', borderRadius: 8, border: '1px solid rgba(255,105,96,.35)', fontSize: 13 }}>
                  <div style={{ fontWeight: 700, color: '#ff6960', marginBottom: 6 }}>
                    ❌ Rejeitado pelo banco — {stepResults[4].scenario?.label}
                  </div>
                  <div style={{ marginBottom: 6 }}><strong>Documento tentado:</strong> <code>{JSON.stringify(stepResults[4].document_attempted)}</code></div>
                  <div style={{ color: 'var(--text-secondary)' }}><strong>Erro:</strong> {stepResults[4].error_message}</div>
                  {stepResults[4].error_detail && (
                    <details style={{ marginTop: 8 }}>
                      <summary style={{ cursor: 'pointer', fontSize: 12, color: 'var(--text-secondary)' }}>
                        📋 <code>errInfo</code> — o banco aponta exatamente qual regra falhou (estruturado)
                      </summary>
                      <pre style={{
                        marginTop: 6, padding: '10px 12px', background: 'var(--bg-subtle)', borderRadius: 6,
                        fontSize: 11, lineHeight: 1.5, maxHeight: 260, overflow: 'auto', whiteSpace: 'pre-wrap',
                      }}>{JSON.stringify(stepResults[4].error_detail, null, 2)}</pre>
                    </details>
                  )}
                  <div style={{ marginTop: 8, color: 'var(--accent)', fontSize: 12 }}>✅ {stepResults[4].note}</div>
                </div>
              )}
            </div>
          </div>
        </div>
      )}

      {/* Documentos na coleção */}
      {docs && (
        <div className="card">
          <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 12 }}>
            <strong style={{ fontSize: 15 }}>
              Documentos na coleção
                <span className={`badge ${docs.constraint_active ? 'badge-green' : docs.schema_active ? 'badge-blue' : 'badge-gray'}`} style={{ marginLeft: 10 }}>
                {docs.constraint_active ? 'CONSTRAINT' : docs.schema_active ? 'STRICT' : 'Schema inativo'}
              </span>
            </strong>
            <button className="btn btn-sm btn-default" onClick={fetchDocs}>↻ Atualizar</button>
          </div>
          {docs.documents.length === 0
            ? <p style={{ color: 'var(--text-secondary)' }}>Nenhum documento. Execute o passo 2 para inserir.</p>
            : docs.documents.map((d, i) => (
                <div key={i} style={{ padding: '8px 12px', background: 'var(--bg-subtle)', borderRadius: 6, marginBottom: 6, fontSize: 12, fontFamily: 'monospace', wordBreak: 'break-all' }}>
                  {JSON.stringify(d)}
                </div>
              ))
          }
        </div>
      )}

      {/* Schema usado */}
      <details className="card schema-code-details">
        <summary>Schema JSON aplicado ao promover para `strict` <span>ver definição completa</span></summary>
        <SyntaxHighlighter language="javascript" style={atomOneDark} customStyle={{ borderRadius: 8, fontSize: 12 }}>
          {SCHEMA_CODE}
        </SyntaxHighlighter>
        <div className="banner banner-info" style={{ marginTop: 12 }}>
          <span>💡</span>
          <div style={{ fontSize: 13 }}>
            O <code>collMod</code> aplica o validador em uma coleção <strong>já existente</strong> — as regras <code>enum</code>, <code>pattern</code> e <code>minimum</code> passam a valer imediatamente para novas escritas.
          </div>
        </div>
      </details>
      <details className="card schema-code-details">
        <summary>Comandos para promover a `constraint` <span>ver definição completa</span></summary>
        <SyntaxHighlighter language="javascript" style={atomOneDark} customStyle={{ borderRadius: 8, fontSize: 12 }}>
          {CONSTRAINT_CODE}
        </SyntaxHighlighter>
        <div className="banner banner-info" style={{ marginTop: 12 }}>
          <span>💡</span>
          <div style={{ fontSize: 13 }}>A primeira tentativa pode falhar e apontar documentos antigos inválidos. Corrija esses documentos e tente de novo. A promoção faz uma leitura da coleção e pode consumir recursos em coleções grandes.</div>
        </div>
      </details>
      <Limites
        titulo="O que a validação de schema não é"
        itens={[
          <><strong>Não há chave estrangeira.</strong> O banco não impõe integridade referencial entre coleções. Um <code>pedidoId</code> apontando para nada é um documento válido.</>,
          <>A validação é <strong>por documento</strong>. Não impõe regras entre documentos ou coleções. Regras entre campos e arrays do próprio documento podem usar expressões.</>,
          <>Com <code>strict</code>, documentos inválidos antigos podem continuar na coleção. <code>constraint</code> verifica os dados existentes ao ativar e garante que todos atendam às regras. Requer MongoDB 9.0+ (introduzido na 9.0, sem rótulo de Preview nas release notes).</>,
          <><code>validationLevel: moderate</code> valida inserts e updates de documentos já válidos; updates de documentos inválidos ficam dispensados; <code>validationAction: warn</code> só registra em log e <strong>aceita a escrita</strong>. Confira qual está valendo antes de chamar isso de garantia.</>,
          <>É <strong>opt-in por coleção</strong>. Coleção nova nasce sem validador nenhum.</>,
          <>Não é transacional entre coleções, e Atlas Triggers rodam depois do fato — não servem para impor invariante no momento da escrita.</>,
          <>Não há versionamento nem ferramenta de migração de schema embutida: a evolução do validador é processo seu.</>,
        ]}
      />

    </div>
  )
}
