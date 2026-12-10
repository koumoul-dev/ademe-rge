const assert = require('assert').strict
const { organismMail, sendOrganismMails } = require('../lib/mail')

const contact = { MAIL_CONTACT: 'oq@example.com', NOM_CONTACT: 'Jeanne Martin' }
const contacts = [contact]
const ftpErrors = [
  'entreprises.csv - 2/10 lignes contiennent des caractères interdits (lignes 3, 4)',
  'liens.csv ligne 12 - le champ "date fin" n\'est pas une date valide - 20260631',
  'la livraison ne contient pas de fichier qualifications.csv'
]
const entries = [{ categorie: 'Valeur au mauvais format', champ: 'email', siret: '1', code_qualification: 'A', valeur: 'bad', message: 'format' }]
const log = { step: async () => {}, info: async () => {}, error: async () => {} }

describe('organism mail', () => {
  it('counts the FTP validation errors by file and keeps their text attachment', () => {
    const mail = organismMail('cnoa', contacts, { ftpErrors })
    assert.deepEqual(mail.to, ['oq@example.com'])
    assert.match(mail.subject, /^Données RGE cnoa : livraison du .* refusée$/)
    assert.match(mail.html, /Bonjour Jeanne Martin,/)
    assert.match(mail.html, /<td[^>]*>liens\.csv<\/td><td[^>]*>1<\/td>/)
    assert.doesNotMatch(mail.html, /20260631/, 'no error detail in the mail body')
    assert.doesNotMatch(mail.text + mail.html, /[—–]|nouvelle version/)
    assert.deepEqual(mail.attachments[0], { filename: 'erreurs.txt', content: ftpErrors.join('\n'), contentType: 'text/plain; charset=utf-8' })
  })

  it('presents the errors of the dataset as the ones of the new version', () => {
    const mail = organismMail('cnoa', contacts, { report: { dataset: { title: 'RGE CNOA', isRest: true }, entries } })
    assert.match(mail.subject, /^Données RGE cnoa : 1 erreur à corriger pour la nouvelle version$/)
    assert.match(mail.text, /Le traitement des données RGE évolue/)
    assert.match(mail.text, /Les lignes en erreur n'ont pas été reprises dans la nouvelle version\./)
    assert.match(mail.text, /Un envoi propre à la transition/)
    assert.match(mail.attachments[0].content, /^\uFEFFcategorie;champ;siret/)
  })

  it('reminds the errors of the last delivery when there is no new one', () => {
    const mail = organismMail('cnoa', contacts, { report: { entries, day: '2026-12-03', reminder: true } })
    assert.match(mail.subject, /^Données RGE cnoa : 1 erreur toujours à corriger pour la nouvelle version$/)
    assert.match(mail.text, /Aucune nouvelle livraison n'a été reçue depuis celle du 03\/12\/2026\./)
    assert.doesNotMatch(mail.text, /a bien été importée/)
  })

  it('gathers both subjects in a single mail with both attachments', () => {
    const mail = organismMail('cnoa', contacts, { ftpErrors, report: { dataset: { title: 'RGE CNOA', isRest: true }, entries } })
    assert.match(mail.subject, /livraison du .* refusée, 1 erreur à corriger pour la nouvelle version$/)
    assert.match(mail.text, /Ce message regroupe deux sujets/)
    assert.deepEqual(mail.attachments.map(a => a.filename.replace(/\d{8}/, 'DAY')), ['erreurs.txt', 'erreurs-cnoa-DAY.csv'])
  })

  it('sends one mail per organism and skips the organisms without contact', async () => {
    const sent = []
    const notifications = new Map([['cnoa', { ftpErrors }], ['lne', { ftpErrors }], ['afnor', {}]])
    await sendOrganismMails(notifications, { cnoa: contacts, afnor: contacts }, async (mail) => sent.push(mail), log)
    assert.deepEqual(sent.map(m => m.subject.split(' :')[0]), ['Données RGE cnoa'])
  })

  it('sends a single mail to every contact of the organism', async () => {
    const sent = []
    const both = [contact, { MAIL_CONTACT: 'qualite@example.com', NOM_CONTACT: 'Paul Durand' }, { NOM_CONTACT: 'Sans adresse' }]
    await sendOrganismMails(new Map([['cnoa', { ftpErrors }]]), { cnoa: both }, async (mail) => sent.push(mail), log)
    assert.equal(sent.length, 1)
    assert.deepEqual(sent[0].to, ['oq@example.com', 'qualite@example.com'])
    assert.match(sent[0].text, /^Bonjour,/)
  })
})
