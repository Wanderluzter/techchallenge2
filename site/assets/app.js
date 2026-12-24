// Diagrama da pipeline e tabela das 30 validações (as mesmas do notebook principal).
(function () {
  const etapas = [
    {
      t: 'Fontes', s: 'BigQuery · Base dos Dados',
      d: '<p>Seis tabelas de <code>basedosdados.br_inep_avaliacao_alfabetizacao</code>. Os códigos (série, rede, presença, preenchimento do caderno, alfabetizado) já chegam como texto, porque a query de extração faz JOIN com a tabela <code>dicionario</code>, e os nomes de UF e município vêm de <code>br_bd_diretorios_brasil</code>.</p>',
      tabelas: [['uf', 'ano, sigla_uf, serie, rede'], ['municipio', 'ano, id_municipio, serie, rede'], ['alunos', 'ano, id_aluno'], ['meta_alfabetizacao_brasil', 'ano, rede'], ['meta_alfabetizacao_uf', 'ano, sigla_uf, rede'], ['meta_alfabetizacao_municipio', 'ano, id_municipio, rede']],
    },
    {
      t: 'Ingestão', s: 'batch e streaming',
      d: '<p><b>Batch</b> para o que é histórico ou muda pouco: cadastros de UF e município, microdados históricos de alunos e metas históricas. <b>Streaming</b> para novas medições de desempenho e revisões de metas, delimitado por (ano, rede) para não reprocessar tudo.</p><p>Extração com <code>bd.read_sql()</code> e CTEs de dicionário, com projeção só das colunas necessárias.</p>',
    },
    {
      t: 'Bronze', s: 'dado bruto e auditável',
      d: '<p>Os dados como vieram do BigQuery, com origem e horário de carga. Histórico completo para auditoria e reprocessamento. <code>bronze_alunos</code>, a maior, é particionada por ano.</p>',
      tabelas: [['bronze_uf', 'ano, sigla_uf, serie, rede'], ['bronze_municipio', 'ano, id_municipio, serie, rede'], ['bronze_alunos', 'ano, id_aluno'], ['bronze_meta_brasil', 'ano, rede'], ['bronze_meta_uf', 'ano, sigla_uf, rede'], ['bronze_meta_municipio', 'ano, id_municipio, rede']],
    },
    {
      t: 'Silver', s: 'limpo e integrado',
      d: '<p>Remoção de duplicatas pelo grão, tratamento de nulos em proficiência, taxa e média de português, checagem de que as proporções por nível somam cerca de 100, e integridade município → UF com o diretório territorial.</p>',
      tabelas: [['silver_dim_uf', 'dimensão de UFs'], ['silver_dim_municipio', 'dimensão de municípios (broadcast join)'], ['silver_indicadores_uf', 'ano, sigla_uf, serie, rede'], ['silver_indicadores_municipio', 'ano, id_municipio, serie, rede'], ['silver_microdados_alunos', 'ano, id_aluno'], ['silver_meta_brasil', 'ano, rede'], ['silver_meta_uf', 'ano, sigla_uf, rede'], ['silver_meta_municipio', 'ano, id_municipio, rede']],
    },
    {
      t: 'Gold', s: 'produtos analíticos',
      d: '<p>Só o que alguém consome é materializado, sempre a partir da Silver.</p>',
      tabelas: [['gold_indicador_municipio', 'dashboards regionais e rankings'], ['gold_gap_meta_resultado', 'meta de 2024 e 2030 contra a taxa realizada'], ['gold_evolucao_temporal', 'série histórica por UF'], ['gold_perfil_proficiencia', 'distribuição por nível de proficiência'], ['gold_painel_executivo', 'visão executiva por ano e rede']],
    },
    {
      t: 'Consumo', s: 'BI, análise e ML',
      d: '<p>Dashboards, análises estatísticas, modelos de machine learning e apoio a políticas públicas. O notebook de ML do repositório treina um Random Forest com tracking no MLflow para apontar municípios em risco de não atingir a meta de 2030, a partir de <code>gold_gap_meta_resultado</code>.</p>',
    },
  ];
  const flow = document.getElementById('flow');
  const detail = document.getElementById('flow-detail');
  etapas.forEach((e, i) => {
    if (i > 0) {
      const a = document.createElement('span');
      a.className = 'arrow';
      a.textContent = '→';
      a.setAttribute('aria-hidden', 'true');
      flow.appendChild(a);
    }
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'node';
    b.innerHTML = `<div class="t">${e.t}</div><div class="s">${e.s}</div>`;
    b.addEventListener('click', () => select(i));
    flow.appendChild(b);
  });
  function select(i) {
    flow.querySelectorAll('.node').forEach((n, j) => n.setAttribute('aria-pressed', j === i ? 'true' : 'false'));
    const e = etapas[i];
    let html = `<h3>${e.t}</h3>${e.d}`;
    if (e.tabelas) {
      html += '<div class="table-wrap" style="margin-top:12px"><table><thead><tr><th>Tabela</th><th>Grão ou uso</th></tr></thead><tbody>' +
        e.tabelas.map(([n, g]) => `<tr><td class="mono">${n}</td><td class="muted">${g}</td></tr>`).join('') + '</tbody></table></div>';
    }
    detail.innerHTML = html;
  }
  select(2);

  // As 30 validações, na ordem do notebook.
  const U = 'Unicidade', C = 'Completude', K = 'Consistência', I = 'Integridade referencial';
  const checks = [
    [U, 'bronze_uf', 'grão único (ano, sigla_uf, serie, rede)'],
    [U, 'bronze_municipio', 'grão único (ano, id_municipio, serie, rede)'],
    [U, 'bronze_alunos', 'grão único (ano, id_aluno)'],
    [U, 'bronze_meta_brasil', 'grão único (ano, rede)'],
    [U, 'bronze_meta_uf', 'grão único (ano, sigla_uf, rede)'],
    [U, 'bronze_meta_municipio', 'grão único (ano, id_municipio, rede)'],
    [U, 'silver_indicadores_uf', 'grão único (ano, sigla_uf, serie, rede)'],
    [U, 'silver_indicadores_municipio', 'grão único (ano, id_municipio, serie, rede)'],
    [U, 'silver_microdados_alunos', 'grão único (ano, id_aluno)'],
    [C, 'bronze_uf', 'ano não nulo'],
    [C, 'bronze_uf', 'sigla_uf não nula'],
    [C, 'bronze_municipio', 'ano não nulo'],
    [C, 'bronze_municipio', 'id_municipio não nulo'],
    [C, 'bronze_alunos', 'ano não nulo'],
    [C, 'bronze_alunos', 'id_aluno não nulo'],
    [C, 'silver_indicadores_uf', 'taxa_alfabetizacao não nula'],
    [C, 'silver_indicadores_municipio', 'taxa_alfabetizacao não nula'],
    [K, 'silver_indicadores_uf', 'taxa_alfabetizacao entre 0 e 100'],
    [K, 'silver_indicadores_municipio', 'taxa_alfabetizacao entre 0 e 100'],
    [K, 'silver_indicadores_uf', 'proporções por nível somam 100 (tolerância de 1)'],
    [K, 'silver_indicadores_municipio', 'proporções por nível somam 100 (tolerância de 1)'],
    [K, 'silver_microdados_alunos', 'proficiência positiva'],
    [K, 'silver_microdados_alunos', 'peso_aluno positivo'],
    [K, 'silver_meta_brasil', 'metas crescentes de 2024 a 2030'],
    [K, 'silver_meta_uf', 'metas crescentes de 2024 a 2030'],
    [K, 'silver_meta_municipio', 'metas crescentes de 2024 a 2030'],
    [I, 'silver_indicadores_municipio', 'município existe no diretório'],
    [I, 'silver_microdados_alunos', 'município existe no diretório'],
    [I, 'silver_meta_uf', 'UF existe no diretório'],
    [I, 'silver_meta_municipio', 'município existe no diretório'],
  ];
  const tbody = document.getElementById('checks');
  const filtros = document.getElementById('filtros');
  const tipos = ['Todas', U, C, K, I];
  function render(tipo) {
    tbody.innerHTML = checks
      .map((c, i) => ({ c, i }))
      .filter(({ c }) => tipo === 'Todas' || c[0] === tipo)
      .map(({ c, i }) => `<tr><td class="num">${i + 1}</td><td>${c[0]}</td><td class="mono">${c[1]}</td><td class="muted">${c[2]}</td></tr>`)
      .join('');
    filtros.querySelectorAll('.chip').forEach((b) => b.setAttribute('aria-pressed', b.dataset.tipo === tipo ? 'true' : 'false'));
  }
  tipos.forEach((t) => {
    const n = t === 'Todas' ? checks.length : checks.filter((c) => c[0] === t).length;
    const b = document.createElement('button');
    b.type = 'button';
    b.className = 'chip';
    b.dataset.tipo = t;
    b.textContent = `${t} (${n})`;
    b.addEventListener('click', () => render(t));
    filtros.appendChild(b);
  });
  render('Todas');
})();
