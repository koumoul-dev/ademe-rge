// main execution method
const { prepareAxiosError, getHttpErrorMessage } = require('./lib/utils')
const { sendOrganismMails } = require('./lib/mail')
const { bilanLines } = require('./lib/bilan')

// an organism without delivery for longer is not synchronised again nor reminded of its errors
const inactiveDays = 90

const fr = (n) => n.toLocaleString('fr')
const plural = (n, word) => `${fr(n)} ${word}${n > 1 ? 's' : ''}`

exports.run = async (context) => {
  // mails are sent at the end, one per organism, even when the run fails after moving a rejected delivery
  const notifications = new Map()
  const notification = (folder) => notifications.get(folder) ?? notifications.set(folder, {}).get(folder)
  const contacts = {}
  // facts per organism, summed up by category at the end of the run
  const bilans = new Map()
  const bilan = (folder) => bilans.get(folder) ?? bilans.set(folder, {}).get(folder)
  try {
    await run(context, notification, contacts, bilan)
  } finally {
    if (context.processingConfig.datasetMode !== 'check') {
      await sendOrganismMails(notifications, contacts, context.sendMail, context.log, bilan)
    }
    const { log, processingConfig } = context
    await log.step('Bilan')
    for (const { level, msg } of bilanLines(processingConfig.folders ?? [], bilans, inactiveDays)) await log[level](msg)
  }
}

const run = async ({ pluginConfig, processingConfig, processingId, dir, axios, ws, log, patchConfig }, notification, contacts, bilan) => {
  const fs = require('fs-extra')
  const path = require('path')

  await log.step('Connexion au serveur FTP')
  const FTPClient = require('promise-ftp')
  const ftp = new FTPClient()
  const serverMessage = await ftp.connect({
    host: 'localhost',
    port: 21,
    user: undefined,
    password: undefined,
    connTimeout: 30000,
    pasvTimeout: 30000,
    autoReconnect: true,
    ...pluginConfig.ftpOptions
  })
  pluginConfig.ftpBasePath = pluginConfig.ftpBasePath || '/www/sites/default/files/private/'
  await log.info('connecté')
  await log.debug(serverMessage)

  await log.step('Récupération des données de référence liées')
  if (!processingConfig.datasetLienDomaineQualif) throw new Error('La configuration ne contient pas de lien vers un jeu de données "Historique RGE"')
  const qualifDomaineLines = (await axios.get(`api/v1/datasets/${processingConfig.datasetLienDomaineQualif.id}/lines`, { params: { size: 10000 } })).data.results
  const qualifDomaine = qualifDomaineLines.reduce((a, qd) => { a[qd.CODE_QUALIFICATION] = qd; return a }, {})
  await log.info(`${qualifDomaineLines.length} lignes dans les données de référence "${processingConfig.datasetLienDomaineQualif.title}"`)
  if (!processingConfig.datasetContactsOrganismes) throw new Error('La configuration ne contient pas de lien vers un jeu de données "Contacts organismes"')
  const contactsOrganismesLines = (await axios.get(`api/v1/datasets/${processingConfig.datasetContactsOrganismes.id}/lines`, { params: { size: 10000 } })).data.results
  for (const contact of contactsOrganismesLines) (contacts[contact.ORGANISME] ??= []).push(contact)
  await log.info(`${contactsOrganismesLines.length} lignes dans les données de référence "${processingConfig.datasetContactsOrganismes.title}"`)
  if (processingConfig.datasetLandingZone && processingConfig.datasetMode !== 'check') {
    await log.info(`synchronisation des fichiers déposés sur le jeu de données "${processingConfig.datasetLandingZone.title}"`)
    await axios.post(`api/v1/datasets/${processingConfig.datasetLandingZone.id}/_sync_attachments_lines`)
  }

  // read .tar.gz uploaded by partners, and move content to archive if it is valid  or error folder otherwise
  const { downloadAndValidate, moveToFtp } = require('./lib/import-validate')
  await log.step('Import des dépôts FTP')
  const noDeposit = []
  for (const folder of processingConfig.folders) {
    const files = await ftp.list(path.join(pluginConfig.ftpBasePath, folder))
    const csvs = files.map(f => f.name).filter(f => ['entreprises.csv', 'qualifications.csv', 'liens.csv'].includes(f))
    if (!csvs.length) {
      noDeposit.push(folder)
      continue
    }
    const errors = await downloadAndValidate(ftp, dir, folder, csvs, pluginConfig.ftpBasePath, log)
    const moved = processingConfig.datasetMode !== 'check'
    if (moved) await moveToFtp(ftp, dir, folder, !!errors.length, pluginConfig.ftpBasePath, log)
    if (errors.length) {
      notification(folder).ftpErrors = errors
      const byFile = new Map()
      for (const error of errors) {
        const file = error.match(/^(\w+\.csv)/)?.[1] ?? 'livraison'
        byFile.set(file, (byFile.get(file) ?? 0) + 1)
      }
      await log.warning(`${folder} : dépôt refusé, ${plural(errors.length, 'erreur')} (${[...byFile].map(([f, n]) => `${f} : ${n}`).join(', ')})${moved ? `, fichiers déplacés dans ${folder}/erreur` : ''}`, errors.slice(0, 20).join('\n'))
      Object.assign(bilan(folder), { deposit: 'refused', ftpErrors: errors.length })
    } else {
      bilan(folder).deposit = 'valid'
      await log.info(`${folder} : dépôt valide (${csvs.join(', ')})${moved ? `, archivé dans ${folder}/archive` : ''}`)
    }
  }
  if (noDeposit.length) await log.info(`aucun dépôt : ${noDeposit.join(', ')}`)

  const datasetSchema = require('./resources/schema.json')
  let dataset
  if (processingConfig.datasetMode === 'create') {
    await log.step('Création du jeu de données')
    dataset = (await axios.post('api/v1/datasets', {
      id: processingConfig.dataset.id,
      title: processingConfig.dataset.title,
      isRest: true,
      schema: datasetSchema,
      extras: { processingId }
    })).data
    await log.info(`jeu de données créé, id="${dataset.id}", title="${dataset.title}"`)
    await patchConfig({ datasetMode: 'update', dataset: { id: dataset.id, title: dataset.title } })
  } else if (processingConfig.datasetMode === 'update') {
    await log.step('Vérification du jeu de données')
    dataset = (await axios.get(`api/v1/datasets/${processingConfig.dataset.id}`)).data
    if (!dataset) throw new Error(`le jeu de données n'existe pas, id${processingConfig.dataset.id}`)
    await log.info(`le jeu de données historique existe, id="${dataset.id}", title="${dataset.title}"`)
  } else if (processingConfig.datasetMode === 'clean_update') {
    await log.step('Vérification du jeu de données')
    dataset = (await axios.get(`api/v1/datasets/${processingConfig.dataset.id}`)).data
    if (!dataset) throw new Error(`le jeu de données n'existe pas, id${processingConfig.dataset.id}`)
    await log.info(`le jeu de données historique existe, id="${dataset.id}", title="${dataset.title}"`)
    await axios.delete(`api/v1/datasets/${processingConfig.dataset.id}/lines`)
    await log.info('le jeu de données a été vidé de ses données')
    await fs.remove(dir)
    await log.info('le répertoire de travail a été vidé de ses données')
  } else if (processingConfig.datasetMode === 'check') {
    return
  }

  // read files in folder/archive and calculate history
  const { day2int, int2day, day2date } = require('./lib/format')
  const moment = require('moment')
  const { readHistoryData } = require('./lib/history')
  const { readDailyState, clearFiles } = require('./lib/daily-state')
  const repairDomains = require('./lib/repair-domains')
  const diffBulk = require('./lib/diff-bulk')
  const { updateOrgaDataset } = require('./lib/orga-dataset')
  for (const folder of processingConfig.folders) {
    await log.step(`Organisme ${folder}`)
    await fs.ensureDir(path.join(dir, folder))
    const files = await ftp.list(path.join(pluginConfig.ftpBasePath, folder, '/archive'))
    let days = Array.from(new Set(files.map(f => f.name.split('-').shift()).filter(f => f.length === 8 && !f.includes('.'))))
      .map(day2date)
    days.sort()
    await log.debug(`livraisons archivées : du ${days[0]} au ${days[days.length - 1]}`)

    const historyData = await readHistoryData(dir, folder)
    let previousState = {}
    let previousDay
    const lastProcessedDay = int2day(historyData.lastProcessedDay)
    if (lastProcessedDay) {
      const nbProcessedDays = days.findIndex(d => d === lastProcessedDay) + 1
      await log.debug(`${nbProcessedDays} livraisons déjà intégrées, la dernière du ${lastProcessedDay}`)
      days = days.slice(nbProcessedDays)
    }

    if (processingConfig.maxDays !== -1 && days.length > processingConfig.maxDays) {
      days = days.slice(0, processingConfig.maxDays)
      await log.info(`nombre de jours restreint par la configuration : ${days.length}`)
    }

    const orgaDataset = (processingConfig.datasetsOrganismes || []).find(d => d.organisme === folder)?.dataset
    // the last synchronisation of the organism dataset, to send its errors again without a new delivery
    const syncPath = path.join(dir, folder, 'orga-sync.json')
    const sync = await fs.pathExists(syncPath) ? await fs.readJson(syncPath) : null
    const synced = sync && orgaDataset && sync.datasetId === orgaDataset.id && sync.day === lastProcessedDay
    const inactive = lastProcessedDay && moment().diff(lastProcessedDay, 'days') > inactiveDays
    const resync = orgaDataset && lastProcessedDay && !days.length && !synced && !inactive

    if (!days.length && !resync) {
      await log.info(`aucune nouvelle livraison depuis le ${lastProcessedDay ?? '(jamais)'}`)
    } else if (days.length > 1) {
      await log.info(`${days.length} livraisons à intégrer, du ${days[0]} au ${days[days.length - 1]}`)
    }

    if (lastProcessedDay && (days.length || resync)) {
      previousState = await readDailyState(ftp, dir, folder, lastProcessedDay, qualifDomaine, pluginConfig.ftpBasePath, log, false)
      previousDay = lastProcessedDay
    }
    for (const day of days) {
      const state = await readDailyState(ftp, dir, folder, day, qualifDomaine, pluginConfig.ftpBasePath, log)
      const { stats, bulk } = await diffBulk(previousState, state, day, historyData, processingConfig)
      await log.info(`historique, livraison du ${day} : ${fr(stats.created)} ouvertures, ${fr(stats.closed)} fermetures, ${fr(stats.updated)} modifications, ${fr(stats.unmodified)} inchangés`)
      for (let i = 0; i < bulk.length; i += 1000) {
        const lines = bulk.slice(i, i + 1000)
        const res = await axios.post(`api/v1/datasets/${dataset.id}/_bulk_lines`, lines)
        if (res.data.nbErrors) await log.error(`historique : ${res.data.nbErrors} échecs sur ${lines.length} lignes à insérer`, res.data.errors)
      }
      historyData.lastProcessedDay = day2int(day)
      await historyData.write()
      if (previousDay) await clearFiles(dir, folder, previousDay, log)
      previousState = state
      previousDay = day
    }
    Object.assign(bilan(folder), { days, lastDay: previousDay ?? lastProcessedDay, inactive: !days.length && inactive })

    if (!orgaDataset) continue
    if (previousDay && (days.length || resync)) {
      if (resync) await log.info(`le jeu « ${orgaDataset.title} » n'a pas été synchronisé avec la livraison du ${previousDay}, nouvel essai`)
      else await log.info(`mise à jour du jeu « ${orgaDataset.title} »`)
      try {
        const report = await updateOrgaDataset(axios, ws, orgaDataset, Object.values(previousState), folder, log)
        if (report) {
          await fs.writeJson(syncPath, { datasetId: orgaDataset.id, day: previousDay, entries: report.entries })
          if (report.entries.length) notification(folder).report = { ...report, day: previousDay }
          bilan(folder).v2 = { status: 'updated', errors: report.entries.length }
        } else {
          bilan(folder).v2 = { status: 'pending' }
        }
      } catch (_err) {
        const err = prepareAxiosError(_err)
        await log.error(`échec de la mise à jour du jeu « ${orgaDataset.title} », nouvel essai au prochain passage : ${getHttpErrorMessage(err) || err.message || err}`)
        bilan(folder).v2 = { status: 'failed' }
      }
    } else if (synced && !inactive && sync.entries.length) {
      // no new delivery: the errors of the last one are sent again, the dataset and its attachment already hold them
      await log.info(`${plural(sync.entries.length, 'erreur')} toujours présente${sync.entries.length > 1 ? 's' : ''} dans la livraison du ${sync.day}, rappel par mail`)
      notification(folder).report = { entries: sync.entries, day: sync.day, reminder: true }
      bilan(folder).v2 = { status: 'reminder', errors: sync.entries.length }
    } else if (synced && !inactive) {
      bilan(folder).v2 = { status: 'uptodate', errors: 0 }
    }
  }
  await repairDomains(axios, dataset, qualifDomaine, log)

  if (processingConfig.datasetLandingZone) {
    await log.info(`synchronisation des fichiers déposés sur le jeu de données "${processingConfig.datasetLandingZone.title}"`)
    await axios.post(`api/v1/datasets/${processingConfig.datasetLandingZone.id}/_sync_attachments_lines`)
  }
}
