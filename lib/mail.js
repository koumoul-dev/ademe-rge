const { toErrorsCSV, countByCategory } = require('./error-report')

const from = 'contact@koumoul.com'

const escape = (value) => String(value ?? '').replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c])
const plural = (n, word) => `${n.toLocaleString('fr')} ${word}${n > 1 ? 's' : ''}`
const today = () => new Date().toLocaleDateString('fr-FR', { timeZone: 'Europe/Paris' })
const stamp = () => new Date().toLocaleDateString('sv-SE', { timeZone: 'Europe/Paris' }).replace(/-/g, '')

const cellStyle = 'padding:6px 10px;border-bottom:1px solid #e0e0e0;text-align:left;vertical-align:top'
const table = (headers, rows) => `<table style="border-collapse:collapse;width:100%;font-size:14px;margin:8px 0 20px">
<tr>${headers.map(h => `<th style="${cellStyle};background:#f3f5f4;font-weight:bold">${escape(h)}</th>`).join('')}</tr>
${rows.map(cells => `<tr>${cells.map(c => `<td style="${cellStyle}">${escape(c)}</td>`).join('')}</tr>`).join('\n')}
</table>`
const textTable = (rows) => rows.map(cells => '  - ' + cells.filter(c => c !== '' && c !== undefined && c !== null).join(' | ')).join('\n')

// blocks: { section } part title, { p } paragraph, { h } heading, { table: [headers, rows] }
const layout = (title, blocks) => `<!DOCTYPE html>
<html lang="fr"><body style="margin:0;padding:24px;background:#f7f7f7;font-family:Arial,Helvetica,sans-serif;color:#222;line-height:1.5">
<div style="max-width:680px;margin:0 auto;background:#fff;border:1px solid #e0e0e0;border-radius:6px;overflow:hidden">
<div style="background:#2e5e4e;color:#fff;padding:16px 24px;font-size:18px;font-weight:bold">${escape(title)}</div>
<div style="padding:20px 24px">
${blocks.map(b => b.section
  ? `<h1 style="font-size:18px;margin:28px 0 12px;padding:6px 12px;border-left:4px solid #2e5e4e;background:#f3f5f4">${escape(b.section)}</h1>`
  : b.h
    ? `<h2 style="font-size:16px;margin:20px 0 4px">${escape(b.h)}</h2>`
    : b.table ? table(...b.table) : `<p style="margin:0 0 12px">${escape(b.p)}</p>`).join('\n')}
</div>
<div style="padding:12px 24px;background:#f3f5f4;font-size:12px;color:#666">Message envoyé automatiquement par le traitement de mise à jour des données RGE.</div>
</div></body></html>`
const textLayout = (blocks) => blocks.map(b => b.section
  ? `\n${b.section.toUpperCase()}\n`
  : b.h ? `\n${b.h}\n` : b.table ? textTable(b.table[1]) + '\n' : b.p + '\n').join('\n')

// "liens.csv ligne 12 - le champ ..." or "entreprises.csv - 3/10 lignes ..." (cf import-validate.js)
const parseFtpError = (error) => {
  const match = error.match(/^(\w+\.csv)(?: ligne (\d+))? ?- ?(.*)$/s)
  return match ? { fichier: match[1], ligne: match[2] ?? '', message: match[3] } : { fichier: '', ligne: '', message: error }
}

const ftpPart = (folder, errors) => {
  const parsed = errors.map(parseFtpError)
  const counts = new Map()
  for (const e of parsed) counts.set(e.fichier || 'livraison', (counts.get(e.fichier || 'livraison') ?? 0) + 1)
  // same attachment as before the new version of the mail, the organisms know it
  const attachment = 'erreurs.txt'
  return {
    attachment: { filename: attachment, content: errors.join('\n'), contentType: 'text/plain; charset=utf-8' },
    blocks: [
      { section: `Votre livraison du ${today()} a été refusée` },
      { p: `Les fichiers déposés sur le serveur FTP n'ont pas été importés : leur validation a relevé ${plural(errors.length, 'erreur')}. Ils ont été déplacés dans le répertoire « erreur » et les données publiées restent celles de votre dernière livraison valide.` },
      { h: 'Erreurs par fichier' },
      { table: [['Fichier', 'Erreurs'], [...counts].map(([f, n]) => [f, n.toLocaleString('fr')])] },
      { h: 'Que faire ?' },
      { p: `La liste complète est dans la pièce jointe ${attachment}. Corrigez les erreurs puis déposez à nouveau les trois fichiers entreprises.csv, qualifications.csv et liens.csv : ils seront importés au prochain passage du traitement.` }
    ]
  }
}

const frenchDay = (day) => day.split('-').reverse().join('/')

const datasetPart = (folder, { entries, day, reminder }) => {
  const attachment = `erreurs-${folder}-${stamp()}.csv`
  return {
    attachment: { filename: attachment, content: toErrorsCSV(entries), contentType: 'text/csv; charset=utf-8' },
    blocks: [
      { section: `Nouvelle version des données RGE : ${plural(entries.length, 'erreur')} ${reminder ? 'toujours ' : ''}à corriger` },
      { p: 'Le traitement des données RGE évolue et applique des contrôles plus stricts : siret vérifié dans la base Sirene, format de chaque champ, doublons.' },
      reminder
        ? { p: `Aucune nouvelle livraison n'a été reçue depuis celle du ${frenchDay(day)}. Ce rappel reprend les erreurs encore présentes dans cette livraison : les lignes concernées ne figurent toujours pas dans la nouvelle version.` }
        : { p: 'Votre dernière livraison valide a bien été importée comme d\'habitude. Les lignes en erreur n\'ont pas été reprises dans la nouvelle version.' },
      { h: 'Erreurs par catégorie' },
      { table: [['Catégorie', 'Erreurs'], countByCategory(entries).map(([c, n]) => [c, n.toLocaleString('fr')])] },
      { h: 'Que faire ?' },
      { p: `La liste complète, triée par catégorie, est dans la pièce jointe ${attachment}. Corrigez ces lignes dans vos prochaines livraisons : elles sont contrôlées de nouveau à chaque mise à jour.` },
      { h: 'Un envoi propre à la transition' },
      { p: 'Ce rapport accompagne exceptionnellement la période de transition vers la nouvelle version : il reprend vos livraisons actuelles pour vous montrer à l\'avance ce qui devra être corrigé. Une fois la transition terminée, vous enverrez vos données directement sur la plateforme, qui signalera les lignes refusées au moment de l\'envoi, avec ses propres messages. Ce mail ne sera alors plus envoyé : les contrôles seront les mêmes, ils se feront simplement à la source.' }
    ]
  }
}

// one mail per organism and run, with the rejected FTP delivery and the errors of the new dataset
// every contact line of the organism receives the same mail
exports.organismMail = (folder, contacts, { ftpErrors, report }) => {
  const parts = []
  if (ftpErrors?.length) parts.push(ftpPart(folder, ftpErrors))
  if (report?.entries.length) parts.push(datasetPart(folder, report))
  if (!parts.length) return null
  const subjects = []
  if (ftpErrors?.length) subjects.push(`livraison du ${today()} refusée`)
  if (report?.entries.length) subjects.push(`${plural(report.entries.length, 'erreur')} ${report.reminder ? 'toujours ' : ''}à corriger pour la nouvelle version`)
  const blocks = [
    { p: contacts.length === 1 && contacts[0].NOM_CONTACT ? `Bonjour ${contacts[0].NOM_CONTACT},` : 'Bonjour,' },
    ...(parts.length > 1 ? [{ p: 'Ce message regroupe deux sujets : le refus de votre dernière livraison, puis les erreurs relevées par la nouvelle version des données RGE.' }] : []),
    ...parts.flatMap(part => part.blocks)
  ]
  return {
    from,
    to: contacts.map(c => c.MAIL_CONTACT).filter(Boolean),
    subject: `Données RGE ${folder} : ${subjects.join(', ')}`,
    text: textLayout(blocks),
    html: layout(`Données RGE : ${folder}`, blocks),
    attachments: parts.map(part => part.attachment)
  }
}

exports.sendOrganismMails = async (notifications, contacts, sendMail, log, bilan) => {
  let first = true
  for (const [folder, notification] of notifications) {
    if (!notification.ftpErrors?.length && !notification.report?.entries.length) continue
    if (first) await log.step('Envoi des mails aux organismes')
    first = false
    const organismContacts = (contacts?.[folder] ?? []).filter(c => c.MAIL_CONTACT)
    if (!organismContacts.length) {
      await log.error(`${folder} : pas de contact dans le jeu « Contacts organismes », aucun mail n'est envoyé`)
      if (bilan) bilan(folder).mail = 'nocontact'
      continue
    }
    const mail = exports.organismMail(folder, organismContacts, notification)
    await log.info(`${folder} : mail à ${mail.to.join(', ')}, « ${mail.subject} »`)
    try {
      await sendMail(mail)
      if (bilan) bilan(folder).mail = 'sent'
    } catch (err) {
      await log.error(`${folder} : échec de l'envoi du mail à ${mail.to.join(', ')} : ${err.message}`)
      if (bilan) bilan(folder).mail = 'failed'
    }
  }
}
