const assert = require('assert').strict
const { diffLines, bulkChunks, updateOrgaDataset } = require('../lib/orga-dataset')
const { toErrorsCSV } = require('../lib/error-report')

const row = (siret, code, extra = {}) => ({ siret, code_qualification: code, nom_entreprise: 'not sent', particulier: true, lien_date_debut: '2024-01-01', ...extra })
const line = (siret, code, extra = {}) => ({ _id: `${siret}-${code}`, siret, code_qualification: code, particulier: true, lien_date_debut: '2024-01-01', ...extra })

const log = { info: async () => {}, debug: async () => {}, warning: async () => {}, error: async () => {} }
const fakeAxios = (dataset, pages = [], responses = []) => {
  const calls = []
  return {
    calls,
    get: async (url, opts) => {
      calls.push(['get', url, opts?.params])
      if (url === `api/v1/datasets/${dataset.id}`) return { data: dataset }
      return { data: pages.shift() }
    },
    post: async (url, body, opts) => {
      calls.push(['post', url, body, opts])
      if (url.endsWith('/_bulk_lines') && responses.length) {
        const data = responses.shift()
        // like axios: a status refused by validateStatus throws
        const status = data.nbErrors && !data.nbOk ? 400 : 200
        if (!(opts?.validateStatus ?? (s => s < 300))(status)) throw new Error(`Request failed with status code ${status}`)
        return { status, data }
      }
      if (url.endsWith('/metadata-attachments')) return { data: { name: body.get('attachment').name, size: 1 } }
      return { data: { nbOk: 1, nbErrors: 0, errors: [] } }
    },
    patch: async (url, body) => { calls.push(['patch', url, body]) },
    delete: async (url) => { calls.push(['delete', url]) }
  }
}
// one journal event per upload
const fakeWs = (...events) => ({ waitFor: async (channel, filter) => { const event = events.shift(); assert.ok(filter(event)); return event } })
const attachedCSV = async (axios) => {
  const upload = axios.calls.find(c => c[1].endsWith('/metadata-attachments'))
  return upload && (await upload[2].get('attachment').text()).replace(/^\uFEFF/, '').split('\r\n').filter(Boolean)
}

describe('diffLines', () => {
  it('sends only new and changed rows, and deletes the lines gone from the rows', () => {
    const lines = [
      line('1', 'A'),
      line('2', 'B', { email: 'old@x.fr' }),
      line('3', 'C'),
      line('4', 'D', { telephone: '' })
    ]
    const rows = [
      row('1', 'A'),
      row('2', 'B', { email: 'new@x.fr' }),
      row('4', 'D', { telephone: undefined }),
      row('5', 'E')
    ]
    const { bulk, stats } = diffLines(lines, rows)
    assert.deepEqual(stats, { upserted: 2, deleted: 1, unmodified: 2, duplicates: 0 })
    assert.deepEqual(bulk.map(op => [op._action, op._id ?? op.siret]), [['createOrUpdate', '2'], ['createOrUpdate', '5'], ['delete', '3-C']])
    assert.equal(bulk[0].email, 'new@x.fr')
    assert.ok(!('nom_entreprise' in bulk[0]), 'only the columns typed by the organisms are sent')
  })

  it('keeps the last of duplicated rows, so that the line is stable from one run to the next', () => {
    const rows = [row('1', 'A', { email: 'first@x.fr' }), row('1', 'A', { email: 'last@x.fr' })]
    const { stats } = diffLines([line('1', 'A', { email: 'last@x.fr' })], rows)
    assert.deepEqual(stats, { upserted: 0, deleted: 0, unmodified: 1, duplicates: 1 })
  })
})

describe('bulkChunks', () => {
  it('keeps every request under the size data-fair processes in memory', () => {
    const ops = Array.from({ length: 2500 }, (_, i) => ({ _action: 'createOrUpdate', siret: String(i).padStart(14, '0'), code_qualification: 'Q1', site_internet: 'https://www.entreprise-é.fr/'.padEnd(200, 'x') }))
    const chunks = bulkChunks(ops)
    assert.deepEqual(chunks.flat(), ops)
    for (const chunk of chunks) assert.ok(Buffer.byteLength(JSON.stringify(chunk)) <= 190000)
    assert.ok(chunks.length > 3)
  })
})

describe('updateOrgaDataset', () => {
  it('reads every page of an editable dataset with the primary key and sends the differences only', async () => {
    const axios = fakeAxios({ id: 'd', isRest: true, primaryKey: ['siret', 'code_qualification'] }, [
      { results: [line('1', 'A')], next: 'http://df/next' },
      { results: [line('2', 'B')] }
    ])
    await updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A'), row('3', 'C')], 'cnoa', log)
    assert.deepEqual(axios.calls.slice(0, 4).map(c => c[1]), ['api/v1/datasets/d', 'api/v1/datasets/d/lines', 'http://df/next', 'api/v1/datasets/d/_bulk_lines'])
    assert.deepEqual(axios.calls[3][2].map(op => op._action), ['createOrUpdate', 'delete'])
  })

  it('replaces every line of an editable dataset without the primary key', async () => {
    const axios = fakeAxios({ id: 'd', isRest: true })
    await updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A')], 'cnoa', log)
    assert.equal(axios.calls[1][1], 'api/v1/datasets/d/_bulk_lines?drop=true')
    assert.equal(axios.calls[1][2][0]._action, 'create')
  })

  it('refuses a dataset that is neither editable nor a file dataset', async () => {
    const axios = fakeAxios({ id: 'd', title: 'Virtuel', isVirtual: true })
    await assert.rejects(updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A')], 'cnoa', log), /ni éditable ni un jeu fichier/)
    assert.equal(axios.calls.length, 1)
  })

  it('uploads the whole file of a file dataset', async () => {
    const axios = fakeAxios({ id: 'd', file: { name: 'old.csv' } })
    await updateOrgaDataset(axios, fakeWs({ type: 'finalize-end' }), { id: 'd' }, [row('1', 'A')], 'cnoa', log)
    const [, url, form, opts] = axios.calls[1]
    assert.equal(url, 'api/v1/datasets/d')
    assert.deepEqual(opts.params, { draft: 'compatibleOrCancel' })
    const file = form.get('file')
    assert.equal(file.name, 'cnoa.csv')
    assert.equal((await file.text()).split('\n')[0], 'siret,telephone,email,site_internet,code_qualification,lien_date_debut,lien_date_fin,url_qualification,nom_certificat,particulier')
  })

  it('sends the upserts again in small chunks when data-fair does not detail every error, and attaches the report', async () => {
    const rows = Array.from({ length: 120 }, (_, i) => row(String(i).padStart(14, '0'), 'A', { email: i < 60 ? 'bad' : 'ok@x.fr' }))
    // wording of a real _bulk_lines error: the regex is repeated in parentheses
    const emailError = (line) => ({ line, error: '/email doit correspondre au format "^[^@;]+@[^@;]+$" (^[^@;]+@[^@;]+$) (valeur : "bad")' })
    const axios = fakeAxios({ id: 'd', isRest: true, primaryKey: ['siret', 'code_qualification'] }, [{ results: [] }], [
      { nbOk: 60, nbErrors: 60, errors: Array.from({ length: 50 }, (_, i) => emailError(i)) },
      { nbOk: 0, nbErrors: 50, errors: Array.from({ length: 50 }, (_, i) => emailError(i)) },
      { nbOk: 40, nbErrors: 10, errors: Array.from({ length: 10 }, (_, i) => emailError(i)) },
      { nbOk: 20, nbErrors: 0, errors: [] }
    ])
    await updateOrgaDataset(axios, null, { id: 'd' }, rows, 'cnoa', log)
    assert.deepEqual(axios.calls.filter(c => c[1].endsWith('/_bulk_lines')).map(c => c[2].length), [120, 50, 50, 20])
    const csv = await attachedCSV(axios)
    assert.equal(csv[0], 'categorie;champ;siret;code_qualification;valeur;message;format_attendu')
    assert.equal(csv.length, 61)
    assert.equal(csv[1], 'Valeur au mauvais format;email;00000000000000;A;bad;n\'a pas le format attendu;"^[^@;]+@[^@;]+$"')
    const [, , patch] = axios.calls.find(c => c[0] === 'patch')
    assert.equal(patch.attachments[0].name, 'erreurs-cnoa.csv')
    assert.match(patch.attachments[0].description, /Valeur au mauvais format : 60/)
  })

  it('reports duplicated rows, Sirene and nomenclature failures sorted by category', async () => {
    const axios = fakeAxios({ id: 'd', isRest: true, primaryKey: ['siret', 'code_qualification'] }, [{ results: [] }], [
      {
        nbOk: 1,
        nbErrors: 2,
        errors: [
          { line: 1, error: 'enrichissement obligatoire en échec (_siret_infos) : siret non trouvé' },
          { line: 2, error: 'enrichissement obligatoire en échec (_rge_domaine-qualification) : code non trouvé' }
        ]
      }
    ])
    await updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A'), row('1', 'A'), row('2', 'B'), row('3', 'Z')], 'cnoa', log)
    const csv = await attachedCSV(axios)
    assert.deepEqual(csv.slice(1).map(l => l.split(';').slice(0, 4).join(';')), [
      'Doublon siret + code qualification;;1;A',
      'Doublon siret + code qualification;;1;A',
      'Enrichissement Sirene en échec (siret inconnu ou non diffusible);siret;2;B',
      'Code qualification inconnu de la nomenclature;code_qualification;3;Z'
    ])
  })

  it('reads the summary of the 400 answer when every line is rejected', async () => {
    const axios = fakeAxios({ id: 'd', isRest: true, primaryKey: ['siret', 'code_qualification'] }, [{ results: [] }], [
      { nbOk: 0, nbErrors: 1, errors: [{ line: 0, error: '/email doit correspondre au format "^x$" (^x$) (valeur : "bad")' }] }
    ])
    const { entries } = await updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A', { email: 'bad' })], 'cnoa', log)
    assert.deepEqual(entries.map(e => [e.siret, e.champ, e.message, e.format_attendu]), [['1', 'email', 'n\'a pas le format attendu', '^x$']])
  })

  it('removes the previous report once the data is clean', async () => {
    const axios = fakeAxios({ id: 'd', isRest: true, primaryKey: ['siret', 'code_qualification'], attachments: [{ name: 'notice.pdf' }, { name: 'erreurs-cnoa.csv' }] }, [{ results: [] }])
    await updateOrgaDataset(axios, null, { id: 'd' }, [row('1', 'A')], 'cnoa', log)
    assert.deepEqual(axios.calls.find(c => c[0] === 'patch')[2], { attachments: [{ name: 'notice.pdf' }] })
    assert.equal(axios.calls.find(c => c[0] === 'delete')[1], 'api/v1/datasets/d/metadata-attachments/erreurs-cnoa.csv')
  })

  const rejectedFile = (rows, diagnostic, ...events) => {
    const axios = fakeAxios({ id: 'd', file: { name: 'old.csv' } })
    const get = axios.get
    axios.get = async (url, opts) => url.endsWith('/cancelled-draft-diagnostic.csv') ? { data: diagnostic } : get(url, opts)
    const ws = fakeWs({ type: 'draft-cancelled', hasDiagnosticFile: true, data: 'automatic cancellation' }, ...events)
    return { axios, run: () => updateOrgaDataset(axios, ws, { id: 'd' }, rows, 'cnoa', log) }
  }
  const uploadedSirets = (axios) => Promise.all(axios.calls.filter(c => c[0] === 'post' && c[1] === 'api/v1/datasets/d')
    .map(async c => (await c[2].get('file').text()).trim().split('\n').slice(1).map(l => l.split(',')[0])))

  it('turns the diagnostic of a rejected file into the same report and sends the file again without the refused lines', async () => {
    const { axios, run } = rejectedFile([row('1', 'A'), row('2', 'B'), row('3', 'C')],
      '﻿line,error_type,field,message,raw_value\n2,validation,telephone,"doit correspondre au format ""tel""",123\n1,extension,_siret_infos,siret non trouvé,\n3,extension,_rge_domaine-qualification,code non trouvé,\n',
      { type: 'draft-validated' })
    await run()
    assert.deepEqual(await uploadedSirets(axios), [['1', '2', '3']])
    const csv = await attachedCSV(axios)
    assert.deepEqual(csv.slice(1), [
      'Enrichissement Sirene en échec (siret inconnu ou non diffusible);siret;1;A;1;siret non trouvé;',
      'Code qualification inconnu de la nomenclature;code_qualification;3;C;C;code non trouvé;',
      'Valeur au mauvais format;telephone;2;B;123;"doit correspondre au format ""tel""";'
    ])
  })

  it('keeps the last of duplicated rows of a file and never sends an empty file', async () => {
    const { axios, run } = rejectedFile([row('1', 'A', { email: 'first' }), row('1', 'A', { email: 'bad' })],
      '﻿line,error_type,field,message,raw_value\n1,validation,email,format,bad\n')
    const { entries } = await run()
    assert.deepEqual(await uploadedSirets(axios), [['1']])
    assert.deepEqual(entries.map(e => [e.categorie, e.valeur]), [
      ['Doublon siret + code qualification', ''],
      ['Doublon siret + code qualification', ''],
      ['Valeur au mauvais format', 'bad']
    ])
  })

  it('fails when data-fair cancels the file without a diagnostic', async () => {
    const axios = fakeAxios({ id: 'd', file: { name: 'old.csv' } })
    const ws = fakeWs({ type: 'draft-cancelled', data: 'automatic cancellation' })
    await assert.rejects(updateOrgaDataset(axios, ws, { id: 'd' }, [row('1', 'A')], 'cnoa', log), /a annulé le fichier/)
  })
})

describe('toErrorsCSV', () => {
  it('opens in columns in a French Excel', () => {
    const csv = toErrorsCSV([{ categorie: 'Autre erreur', champ: '', message: 'a;b' }])
    assert.ok(csv.startsWith('\uFEFFcategorie;'))
    assert.ok(csv.endsWith('Autre erreur;;;;;"a;b";\r\n'))
  })
})
