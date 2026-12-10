// facts gathered per organism during the run, turned into one line per category at the end
// deposit: 'valid' | 'refused', ftpErrors, days: [day], lastDay, inactive, v2: { status, errors }, mail
const fr = (n) => n.toLocaleString('fr')
const plural = (n, word) => `${fr(n)} ${word}${n > 1 ? 's' : ''}`
const list = (items) => `(${items.length}) : ${items.join(', ')}`

exports.bilanLines = (folders, bilans, inactiveDays) => {
  const lines = []
  const of = (filter) => folders.filter(f => bilans.has(f) && filter(bilans.get(f)))
  const add = (level, label, items) => { if (items.length) lines.push({ level, msg: `${label} ${list(items)}` }) }
  const get = (f) => bilans.get(f)

  const deposits = of(b => b.deposit)
  lines.push({ level: 'info', msg: deposits.length ? `dépôts FTP reçus ${list(deposits)}` : 'dépôts FTP reçus : aucun' })
  add('warning', 'dépôts refusés, erreurs v1', of(b => b.deposit === 'refused').map(f => `${f} (${plural(get(f).ftpErrors, 'erreur')})`))
  add('info', 'livraisons intégrées à l\'historique', of(b => b.days?.length).map(f => {
    const days = get(f).days
    return days.length > 1 ? `${f} (${days.length} livraisons, du ${days[0]} au ${days[days.length - 1]})` : `${f} (${days[0]})`
  }))

  const v2 = (...status) => of(b => status.includes(b.v2?.status))
  add('info', 'jeux v2 mis à jour', v2('updated'))
  add('warning', 'erreurs v2 à corriger', v2('updated', 'reminder').filter(f => get(f).v2.errors)
    .map(f => `${f} (${fr(get(f).v2.errors)}${get(f).v2.status === 'reminder' ? `, livraison du ${get(f).lastDay}` : ''})`))
  add('info', 'jeux v2 sans erreur', v2('updated', 'uptodate').filter(f => !get(f).v2.errors))
  add('error', 'échecs de mise à jour v2, nouvel essai au prochain passage', v2('failed'))
  add('warning', 'jeux v2 encore en traitement par data-fair, erreurs relevées au prochain passage', v2('pending'))

  add('info', 'mails envoyés', of(b => b.mail === 'sent'))
  add('error', 'mails en échec', of(b => b.mail === 'failed'))
  add('error', 'erreurs sans contact pour le mail', of(b => b.mail === 'nocontact'))

  add('info', `sans livraison depuis plus de ${inactiveDays} jours, ni synchronisés ni relancés`, of(b => b.inactive).map(f => `${f} (${get(f).lastDay})`))
  add('info', 'jamais livrés', of(b => !b.lastDay && !b.days?.length))
  return lines
}
