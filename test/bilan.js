const assert = require('assert').strict
const { bilanLines } = require('../lib/bilan')

describe('bilanLines', () => {
  it('lists the organisms by category', () => {
    const bilans = new Map([
      ['cnoa', { deposit: 'valid', days: ['2026-12-10'], lastDay: '2026-12-10', v2: { status: 'updated', errors: 8 }, mail: 'sent' }],
      ['qualibat', { deposit: 'refused', ftpErrors: 3, days: [], lastDay: '2026-12-09', v2: { status: 'failed' }, mail: 'sent' }],
      ['lne', { days: [], lastDay: '2026-12-04', v2: { status: 'reminder', errors: 2 }, mail: 'nocontact' }],
      ['afnor', { days: [], lastDay: '2026-12-05', v2: { status: 'uptodate', errors: 0 } }],
      ['cequami', { days: [], lastDay: '2022-05-21', inactive: true }],
      ['ademe', { days: [] }]
    ])
    const lines = bilanLines(['cequami', 'cnoa', 'qualibat', 'lne', 'afnor', 'ademe'], bilans, 90).map(l => `${l.level} ${l.msg}`)
    assert.deepEqual(lines, [
      'info dépôts FTP reçus (2) : cnoa, qualibat',
      'warning dépôts refusés, erreurs v1 (1) : qualibat (3 erreurs)',
      'info livraisons intégrées à l\'historique (1) : cnoa (2026-12-10)',
      'info jeux v2 mis à jour (1) : cnoa',
      'warning erreurs v2 à corriger (2) : cnoa (8), lne (2, livraison du 2026-12-04)',
      'info jeux v2 sans erreur (1) : afnor',
      'error échecs de mise à jour v2, nouvel essai au prochain passage (1) : qualibat',
      'info mails envoyés (2) : cnoa, qualibat',
      'error erreurs sans contact pour le mail (1) : lne',
      'info sans livraison depuis plus de 90 jours, ni synchronisés ni relancés (1) : cequami (2022-05-21)',
      'info jamais livrés (1) : ademe'
    ])
  })
})
