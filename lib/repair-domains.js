module.exports = async (axios, dataset, qualifDomaine, log) => {
  await log.step('Finalisation')
  const missing = (await axios.get(`api/v1/datasets/${dataset.id}/values_agg`, { params: { field: 'code_qualification', domaine_in: 'Inconnu', agg_size: 1000 } })).data.aggs
  if (missing.length) {
    const repairable = missing.filter(m => qualifDomaine[m.value])
    const unknown = missing.filter(m => !qualifDomaine[m.value])
    if (unknown.length) await log.warning(`historique : ${unknown.length} codes qualification toujours absents du référentiel des domaines (lignes en domaine « Inconnu ») : ${unknown.map(m => `${m.value} (${m.total})`).join(', ')}`)
    for (const qualification of repairable) {
      const domaine = qualifDomaine[qualification.value]
      const toUpdate = (await axios.get(`api/v1/datasets/${dataset.id}/lines`, { params: { code_qualification_in: qualification.value, domaine_in: 'Inconnu', size: 10000, select: '_id' } })).data.results
      await log.info(`historique : domaine désormais connu pour ${qualification.value}, ${toUpdate.length} lignes corrigées`)

      const bulk = toUpdate.map(d => ({
        _action: 'patch',
        _id: d._id,
        organisme: domaine.ORGANISME || 'Non renseigné',
        domaine: domaine.DOMAINE_TRAVAUX || 'Non renseigné',
        meta_domaine: domaine.TITRE_DOMAINE || 'Non renseigné'
      }))
      await axios.post(`api/v1/datasets/${dataset.id}/_bulk_lines`, bulk)
    }
  } else {
    await log.info('historique : aucun domaine inconnu')
  }
}
