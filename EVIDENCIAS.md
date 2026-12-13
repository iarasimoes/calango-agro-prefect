# Roteiro para evidencias.pdf

O relatório final está em `evidencias.pdf`. Este arquivo mantém o roteiro de reprodução das capturas reais. Oculte credenciais e identifique testes controlados.

1. Infraestrutura: `docker compose ps` e Work Pools > calango-pool > Workers (Online).
2. Secret Block: Blocks > openweathermap-api-key, valor mascarado (não revele o conteúdo).
3. Agendamento: Deployments > coleta-climatica/diaria > Schedule; 06:00, America/Sao_Paulo. Indenização sem schedule.
4. Paralelismo: Flow Runs > coleta; gráfico de tasks com várias capturas simultâneas e logs de falhas/suspeitas, se ocorrerem. Para comprovar esses casos sem adulterar a carteira, use testes controlados identificados como tais.
5. Automation: tela da regra `coleta-concluida-dispara-indenizacao`, filtro Completed e ação; run downstream automática, logs com decisões e totais.
6. Falha: repetir coleta com chave inválida; Failed, logs sem URL/chave, nenhuma nova run downstream para a coleta falha. Mostrar lista de runs com horários e IDs. Restaurar chave válida.
7. Auditoria: abrir data/AAAA-MM-DD/UUID/coleta.json e decisoes.json de uma coleta aprovada, exibindo data, resultados e totais. Mostrar também coleta reprovada sem decisões se útil.
