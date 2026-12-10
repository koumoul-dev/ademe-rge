const { toCSV } = require('./format')
const { restErrorEntries, diagnosticEntries, diagnosticLines, duplicateEntries, publishErrorReport } = require('./error-report')

// the columns typed by the organisms, data-fair computes the other ones of the ADEME format (Sirene and qualification extensions)
const fields = ['siret', 'telephone', 'email', 'site_internet', 'code_qualification', 'lien_date_debut', 'lien_date_fin', 'url_qualification', 'nom_certificat', 'particulier']

const lineKey = (line) => `${line.siret}|${line.code_qualification}`
const cell = (value) => value === undefined || value === null ? '' : String(value)
const pick = (row) => Object.fromEntries(fields.map(f => [f, row[f]]))

// bulk operations turning the current lines of the dataset into the rows, lines are addressed by the primary key siret + code_qualification
exports.diffLines = (lines, rows) => {
  const linesByKey = new Map(lines.map(line => [lineKey(line), line]))
  // a key can hold one line only: the last row wins, otherwise duplicated rows would overwrite each other on every run
  const rowsByKey = new Map(rows.map(row => [lineKey(row), row]))
  const bulk = []
  const stats = { upserted: 0, deleted: 0, unmodified: 0, duplicates: rows.length - rowsByKey.size }
  for (const [key, row] of rowsByKey) {
    const line = linesByKey.get(key)
    if (line && fields.every(f => cell(line[f]) === cell(row[f]))) {
      stats.unmodified += 1
    } else {
      bulk.push({ _action: 'createOrUpdate', ...pick(row) })
      stats.upserted += 1
    }
  }
  for (const [key, line] of linesByKey) {
    if (!rowsByKey.has(key)) {
      bulk.push({ _action: 'delete', _id: line._id })
      stats.deleted += 1
    }
  }
  return { bulk, stats }
}

// data-fair details 50 errors per request at most
// (TransactionStream in https://github.com/data-fair/data-fair/blob/master/api/src/datasets/utils/rest.ts)
const maxDetailedErrors = 50

const fr = (n) => n.toLocaleString('fr')

// returns the error report entries of the rejected operations, counts gets the totals of data-fair's answers
const sendLines = async (axios, url, ops, log, counts, retry = true) => {
  // when no line goes through, data-fair answers 400 with the same summary
  const res = await axios.post(url, ops, { validateStatus: status => status < 300 || status === 400 })
  const result = res.data
  if (typeof result?.nbErrors !== 'number') throw new Error(`échec de l'envoi des lignes (${res.status}) : ${JSON.stringify(result)}`)
  if (counts) {
    counts.requests += 1
    counts.ok += result.nbOk
    counts.errors += result.nbErrors
  }
  if (!result.nbErrors) return []
  // resending an upsert is harmless (unchanged lines answer 304), so the upserts are sent again in chunks small enough to get every error
  const upserts = ops.filter(op => op._action === 'createOrUpdate')
  if (retry && result.nbErrors > result.errors.length && upserts.length > maxDetailedErrors) {
    await log.debug(`${result.nbErrors} erreurs dont ${result.errors.length} détaillées, nouvel envoi par paquets de ${maxDetailedErrors} pour les relever toutes`)
    const entries = []
    for (let i = 0; i < upserts.length; i += maxDetailedErrors) {
      entries.push(...await sendLines(axios, url, upserts.slice(i, i + maxDetailedErrors), log, null, false))
    }
    return entries
  }
  const entries = result.errors.flatMap(e => restErrorEntries(e.error, ops[e.line]))
  if (result.nbErrors > result.errors.length) {
    entries.push(...restErrorEntries(`${result.nbErrors - result.errors.length} autres lignes refusées sans détail`))
  }
  return entries
}

const sendAll = async (axios, url, chunks, log) => {
  const counts = { requests: 0, ok: 0, errors: 0 }
  const entries = []
  for (const chunk of chunks) entries.push(...await sendLines(axios, url, chunk, log, counts))
  await log.info(`envoi terminé (${counts.requests} requête${counts.requests > 1 ? 's' : ''}) : ${fr(counts.ok)} acceptée${counts.ok > 1 ? 's' : ''}, ${fr(counts.errors)} refusée${counts.errors > 1 ? 's' : ''}`)
  return entries
}

// a request bigger than this goes async in data-fair, which a dataset with a mandatory extension refuses
// (maxBulkChars in https://github.com/data-fair/data-fair/blob/master/api/config/default.mjs, checked on the content-length)
const maxBulkBytes = 190000

exports.bulkChunks = (ops) => {
  const chunks = []
  let chunk = []
  let size = 2
  for (const op of ops) {
    const opSize = Buffer.byteLength(JSON.stringify(op)) + 1
    if (chunk.length && (size + opSize > maxBulkBytes || chunk.length >= 1000)) {
      chunks.push(chunk)
      chunk = []
      size = 2
    }
    chunk.push(op)
    size += opSize
  }
  if (chunk.length) chunks.push(chunk)
  return chunks
}

const journalTimeout = 10 * 60 * 1000

// data-fair processes an uploaded file asynchronously: wait for its decision, then fetch its diagnostic of the rejected lines
// (journal events: https://github.com/data-fair/data-fair/blob/master/api/src/workers/batch-processor/process-file.ts)
const watchFile = (ws, axios, log, datasetId) => {
  const eventPromise = ws.waitFor(`datasets/${datasetId}/journal`, (event) => {
    if (event.type === 'error' || event.type === 'error-retry') log.warning(`data-fair : ${event.data}`)
    return ['finalize-end', 'draft-validated', 'draft-cancelled'].includes(event.type) || (event.type === 'validation-error' && event.hasDiagnosticFile)
  }, journalTimeout)
  eventPromise.catch(() => {})
  return async () => {
    let event
    try {
      event = await eventPromise
    } catch (err) {
      if (!err.message?.startsWith('Timeout of')) throw err
      await log.warning(`data-fair traite encore le fichier après ${journalTimeout / 60000} min, ses erreurs ne sont pas relevées`)
      return null
    }
    if (event.type === 'finalize-end' && event.draft) await log.warning('le nouveau fichier reste en brouillon : à valider ou annuler depuis la page du jeu de données')
    if (event.type === 'draft-cancelled' && !event.hasDiagnosticFile) throw new Error(`data-fair a annulé le fichier : ${event.data}`)
    if (!event.hasDiagnosticFile) return ''
    await log.warning(`data-fair a refusé des lignes du fichier : ${event.data}`)
    const diagnostic = event.type === 'draft-cancelled' ? 'cancelled-draft-diagnostic.csv' : 'validation-diagnostic.csv'
    return (await axios.get(`api/v1/datasets/${datasetId}/${diagnostic}`, { params: { draft: true }, responseType: 'text' })).data
  }
}

// returns the validation diagnostic of the file, '' when it was accepted, null when data-fair did not decide in time
const uploadFile = async (axios, ws, datasetId, rows, folder, log) => {
  const diagnostic = watchFile(ws, axios, log, datasetId)
  const form = new FormData()
  form.append('file', new Blob([toCSV(fields, rows)], { type: 'text/csv' }), `${folder}.csv`)
  // a file with refused lines is cancelled at once: the dataset keeps its previous file and no draft is left behind
  await axios.post(`api/v1/datasets/${datasetId}`, form, { params: { draft: 'compatibleOrCancel' }, maxBodyLength: Infinity })
  await log.info(`fichier de ${fr(rows.length)} lignes envoyé, attente de son traitement par data-fair`)
  const start = Date.now()
  const csv = await diagnostic()
  if (csv !== null) await log.info(`fichier traité par data-fair en ${Math.round((Date.now() - start) / 1000)} s${csv ? '' : ', toutes les lignes sont acceptées'}`)
  return csv
}

// an editable dataset only receives the differences, a file dataset gets its whole file replaced
// returns the dataset and the error report entries, null when data-fair did not decide on the file in time
exports.updateOrgaDataset = async (axios, ws, orgaDataset, rows, folder, log) => {
  const dataset = (await axios.get(`api/v1/datasets/${orgaDataset.id}`)).data
  if (!dataset.isRest) {
    if (!dataset.file) throw new Error(`le jeu de données ${dataset.title} (${dataset.id}) n'est ni éditable ni un jeu fichier`)
    // data-fair refuses the whole file for a single bad line: keep the last of duplicated rows, like the editable datasets
    const uniqueRows = [...new Map(rows.map(row => [lineKey(row), row])).values()]
    const entries = duplicateEntries(rows, lineKey)
    if (uniqueRows.length < rows.length) await log.warning(`${fr(rows.length - uniqueRows.length)} lignes en double sur siret, code_qualification : seule la dernière est gardée`)
    const csv = await uploadFile(axios, ws, orgaDataset.id, uniqueRows, folder, log)
    if (csv === null) return null
    if (csv) {
      entries.push(...diagnosticEntries(csv, uniqueRows))
      // then the file is sent again without the refused lines, so that the valid ones are published
      const refused = diagnosticLines(csv)
      const validRows = uniqueRows.filter((_, i) => !refused.has(i + 1))
      if (!validRows.length) {
        await log.warning('aucune ligne valide, le jeu de données garde son fichier précédent')
      } else {
        await log.info(`nouvel envoi du fichier sans les ${fr(uniqueRows.length - validRows.length)} lignes refusées`)
        const csv2 = await uploadFile(axios, ws, orgaDataset.id, validRows, folder, log)
        if (csv2 === null) return null
        if (csv2) entries.push(...diagnosticEntries(csv2, validRows))
      }
    }
    await publishErrorReport(axios, orgaDataset.id, folder, entries, log)
    return { dataset, entries }
  }
  if ([...(dataset.primaryKey ?? [])].sort().join(',') !== 'code_qualification,siret') {
    // without this primary key the lines cannot be addressed, a diff would duplicate them
    await log.warning('le jeu de données n\'a pas la clé primaire siret, code_qualification : toutes ses lignes sont remplacées')
    const entries = await sendAll(axios, `api/v1/datasets/${orgaDataset.id}/_bulk_lines?drop=true`, [rows.map(row => ({ _action: 'create', ...pick(row) }))], log)
    await publishErrorReport(axios, orgaDataset.id, folder, entries, log)
    return { dataset, entries }
  }
  let res = await axios.get(`api/v1/datasets/${orgaDataset.id}/lines`, { params: { size: 10000, select: ['_id', ...fields].join(',') } })
  const lines = res.data.results
  while (res.data.next) {
    res = await axios.get(res.data.next)
    lines.push(...res.data.results)
  }
  const { bulk, stats } = exports.diffLines(lines, rows)
  const entries = duplicateEntries(rows, lineKey)
  if (stats.duplicates) await log.warning(`${fr(stats.duplicates)} lignes en double sur siret, code_qualification : seule la dernière est gardée`)
  await log.info(`différences avec le jeu de données : ${fr(stats.upserted)} lignes à créer ou modifier, ${fr(stats.deleted)} à supprimer, ${fr(stats.unmodified)} inchangées`)
  if (bulk.length) entries.push(...await sendAll(axios, `api/v1/datasets/${orgaDataset.id}/_bulk_lines`, exports.bulkChunks(bulk), log))
  await publishErrorReport(axios, orgaDataset.id, folder, entries, log)
  return { dataset, entries }
}
