const parse = require('csv-parse/lib/sync')

const categories = {
  duplicate: 'Doublon siret + code qualification',
  extension: 'Enrichissement Sirene en échec (siret inconnu ou non diffusible)',
  qualification: 'Code qualification inconnu de la nomenclature',
  required: 'Champ obligatoire manquant',
  format: 'Valeur au mauvais format',
  other: 'Autre erreur'
}
const categoryOrder = Object.values(categories)

const columns = ['categorie', 'champ', 'siret', 'code_qualification', 'valeur', 'message', 'format_attendu']

const csvCell = (value) => {
  if (value === undefined || value === null) return ''
  const str = String(value)
  return /[";\r\n]/.test(str) ? `"${str.replace(/"/g, '""')}"` : str
}

// the regex of a pattern gets its own column after a readable message, and the value has its own column too
// a named format ("email", "uri"...) is kept in the message, anything else is a regex
// REST errors repeat the regex in parentheses (errorsText in https://github.com/data-fair/data-fair/blob/master/shared/ajv.js)
const patternError = /doit correspondre au format "(.+?)"(?: \(\1\))?(?= \(valeur : |$)/
const patternOf = (message) => {
  const pattern = message.match(patternError)?.[1]
  return pattern && !/^[a-z][\w-]*$/i.test(pattern) ? pattern : ''
}
const clarify = (message) => (patternOf(message) ? message.replace(patternError, 'n\'a pas le format attendu') : message)
  .replace(/ \(valeur : .*\)$/, '')

// one entry per (line, field)
const entry = (category, field, row, message) => ({
  categorie: category,
  champ: field,
  siret: row?.siret,
  code_qualification: row?.code_qualification,
  valeur: field && row ? row[field] : '',
  message: clarify(message),
  format_attendu: patternOf(message)
})

// a failed mandatory enrichment names its extension key (propertyPrefix), e.g. _siret_infos or _rge_domaine-qualification
const extensionEntry = (key, row, message) => /qualification/.test(key)
  ? entry(categories.qualification, 'code_qualification', row, message)
  : entry(categories.extension, 'siret', row, message)

// a REST line error joins its ajv errors with ", " and starts each one with the JSON pointer of its field
// (errorsText in https://github.com/data-fair/data-fair/blob/master/shared/ajv.js)
exports.restErrorEntries = (message, row) => {
  const extension = message.match(/^enrichissement obligatoire en échec \(([^)]*)\) : /)
  if (extension) return [extensionEntry(extension[1], row, message.slice(extension[0].length))]
  if (message.includes('identifiant de ligne est déjà utilisé')) return [entry(categories.duplicate, '', row, message)]
  return message.split(/, (?=\/\w+ |requiert la propriété )/).map(part => {
    const required = part.match(/^requiert la propriété (\w+)/)
    if (required) return entry(categories.required, required[1], row, `le champ ${required[1]} est obligatoire`)
    const pointer = part.match(/^\/(\w+) /)
    if (pointer) return entry(categories.format, pointer[1], row, part.slice(pointer[0].length))
    return entry(categories.other, '', row, part)
  })
}

// the validation diagnostic of a file dataset, its line numbers are 1-based in the uploaded rows
// (DiagnosticWriter in https://github.com/data-fair/data-fair/blob/master/api/src/datasets/utils/diagnostic-file.ts)
exports.diagnosticEntries = (csv, rows) => parse(csv, { bom: true, columns: true }).map(d => {
  const row = rows[Number(d.line) - 1]
  if (d.error_type === 'extension') return extensionEntry(d.field, row, d.message)
  if (d.error_type === 'unicity') return entry(categories.duplicate, d.field, row, d.message)
  const required = d.message.match(/^requiert la propriété (\w+)/)
  if (required) return entry(categories.required, required[1], row, `le champ ${required[1]} est obligatoire`)
  return { ...entry(d.field ? categories.format : categories.other, d.field, row, d.message), valeur: d.raw_value }
})

exports.diagnosticLines = (csv) => new Set(parse(csv, { bom: true, columns: true }).map(d => Number(d.line)))

exports.duplicateEntries = (rows, lineKey) => {
  const indexesByKey = new Map()
  rows.forEach((row, i) => indexesByKey.set(lineKey(row), [...(indexesByKey.get(lineKey(row)) ?? []), i]))
  return [...indexesByKey.values()].filter(indexes => indexes.length > 1).flatMap(indexes => indexes.map(i =>
    entry(categories.duplicate, '', rows[i], `ce couple siret + code qualification apparaît ${indexes.length} fois, seule la dernière ligne est gardée`)))
}

exports.sortEntries = (entries) => [...entries].sort((a, b) =>
  categoryOrder.indexOf(a.categorie) - categoryOrder.indexOf(b.categorie) ||
    a.champ.localeCompare(b.champ) ||
    String(a.siret ?? '').localeCompare(String(b.siret ?? '')) ||
    String(a.code_qualification ?? '').localeCompare(String(b.code_qualification ?? '')))

exports.toErrorsCSV = (entries) => {
  const sorted = exports.sortEntries(entries)
  // BOM and ";" so that the file opens in columns in a French Excel
  return '\uFEFF' + [columns, ...sorted.map(e => columns.map(c => e[c]))].map(cells => cells.map(csvCell).join(';')).join('\r\n') + '\r\n'
}

exports.countByCategory = (entries) => {
  const counts = new Map()
  for (const e of entries) counts.set(e.categorie, (counts.get(e.categorie) ?? 0) + 1)
  return categoryOrder.filter(c => counts.has(c)).map(c => [c, counts.get(c)])
}

const summary = (entries) => exports.countByCategory(entries).map(([c, n]) => `- ${c} : ${n.toLocaleString('fr')}`).join('\n')

// the report replaces the previous one under the same name, and disappears once the data is clean
exports.publishErrorReport = async (axios, datasetId, folder, entries, log) => {
  const name = `erreurs-${folder}.csv`
  const dataset = (await axios.get(`api/v1/datasets/${datasetId}`)).data
  const others = (dataset.attachments ?? []).filter(a => a.name !== name)
  const existing = (dataset.attachments ?? []).find(a => a.name === name)
  if (!entries.length) {
    if (existing) {
      await axios.patch(`api/v1/datasets/${datasetId}`, { attachments: others })
      await axios.delete(`api/v1/datasets/${datasetId}/metadata-attachments/${encodeURIComponent(name)}`)
      await log.info(`plus aucune erreur, la pièce jointe ${name} est retirée du jeu de données`)
    }
    return
  }
  const form = new FormData()
  form.append('attachment', new Blob([exports.toErrorsCSV(entries)], { type: 'text/csv' }), name)
  const uploaded = (await axios.post(`api/v1/datasets/${datasetId}/metadata-attachments`, form, { maxBodyLength: Infinity })).data
  const date = new Date().toLocaleString('fr-FR', { timeZone: 'Europe/Paris' })
  const attachment = {
    ...uploaded,
    type: 'file',
    title: 'Erreurs de la dernière mise à jour',
    description: `Lignes refusées ou corrigées lors de la mise à jour du ${date}, triées par catégorie d'erreur :\n\n${summary(entries)}`
  }
  await axios.patch(`api/v1/datasets/${datasetId}`, { attachments: [...others, attachment] })
  await log.warning(`${entries.length.toLocaleString('fr')} erreur${entries.length > 1 ? 's' : ''} dans les données de l'organisme, détail dans la pièce jointe ${name} du jeu de données`)
}
