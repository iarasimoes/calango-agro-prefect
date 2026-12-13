import os
from datetime import datetime
from zoneinfo import ZoneInfo
import requests
from prefect import flow, task, get_run_logger
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.cache_policies import NO_CACHE
from flows.core import ler_carteira, resumo_meteo, qualidade, coleta_aprovada, pasta_run, gravar_json, numero

TZ = 'America/Sao_Paulo'

def consultar(url, params, fonte):
    # Nunca propagar URL, request, response body ou exception original ao Prefect.
    try:
        r = requests.get(url, params=params, timeout=(5,20))
        if r.status_code!=200:
            raise RuntimeError(f'{fonte}: HTTP {r.status_code}')
        return r.json()
    except (requests.RequestException, ValueError) as exc:
        raise RuntimeError(f'{fonte}: {type(exc).__name__}') from None

@task(name='ler-carteira', cache_policy=NO_CACHE)
def carteira():
    return ler_carteira(os.getenv('CARTEIRA_PATH','carteira.csv'))

@task(name='capturar-municipio', task_run_name='captura-{municipio[municipio]}', retries=2, retry_delay_seconds=[5,15], cache_policy=NO_CACHE)
def capturar(municipio, referencia):
    log=get_run_logger()
    nome=municipio['municipio']
    try:
        # O segredo é lido dentro da task, nunca passado como parâmetro.
        key=Secret.load('openweathermap-api-key').get()
    except Exception:
        raise RuntimeError('Não foi possível carregar o Secret Block') from None
    lat,lon=municipio['latitude'],municipio['longitude']
    meteo=consultar('https://api.open-meteo.com/v1/forecast',dict(latitude=lat,longitude=lon,past_days=30,forecast_days=7,daily='precipitation_sum',current='temperature_2m',timezone=TZ),'Open-Meteo')
    owm=consultar('https://api.openweathermap.org/data/2.5/weather',dict(lat=lat,lon=lon,appid=key,units='metric'),'OpenWeatherMap')
    try:
        chuva,previsao,t1=resumo_meteo(meteo,referencia)
        t2=numero(owm['main']['temp'])
    except (KeyError,TypeError,ValueError,IndexError):
        raise RuntimeError('Resposta climática incompleta ou inválida') from None
    status=qualidade(t1,t2)
    if status=='suspeito': log.warning('%s SUSPEITO: temperaturas %.2f / %.2f',nome,t1,t2)
    else: log.info('%s OK: chuva30d=%.2f previsão7d=%.2f',nome,chuva,previsao)
    return dict(municipio,status=status,chuva_30d=chuva,previsao_7d=previsao,temperatura_open_meteo=t1,temperatura_openweathermap=t2,diferenca_temperatura=round(abs(t1-t2),4),motivo='Diferença de temperatura > 3 °C' if status=='suspeito' else None)

@task(name='persistir-coleta', cache_policy=NO_CACHE)
def persistir(referencia, run_id, apolices, resultados):
    falhas=sum(r['status']=='falha' for r in resultados)
    aprovado=coleta_aprovada(falhas,len(resultados))
    path=pasta_run(referencia,run_id)
    gravar_json(path/'coleta.json',dict(data=referencia,run_id=run_id,aprovado=aprovado,total_municipios=len(resultados),falhas=falhas,suspeitos=sum(r['status']=='suspeito' for r in resultados),apolices=apolices,municipios=resultados))
    # Índice por UUID: a automation passa apenas a identidade da execução upstream.
    from pathlib import Path
    gravar_json(Path(os.getenv('AUDIT_DIR','data'))/'index'/f'{run_id}.json',dict(data=referencia))
    return aprovado

@flow(name='coleta-climatica', task_runner=ThreadPoolTaskRunner(max_workers=8))
def coleta():
    log=get_run_logger()
    referencia=datetime.now(ZoneInfo(TZ)).date().isoformat()
    run_id=str(flow_run.id)
    apolices,municipios=carteira()
    log.info('%d apólices, %d municípios únicos; data %s',len(apolices),len(municipios),referencia)
    futures=[capturar.submit(m,referencia) for m in municipios]
    resultados=[]
    for m,f in zip(municipios,futures):
        try: resultados.append(f.result())
        except Exception:
            log.error('%s FALHA após retries',m['municipio'])
            resultados.append(dict(m,status='falha',motivo='Captura falhou após tentativas'))
    aprovado=persistir(referencia,run_id,apolices,resultados)
    falhas=sum(r['status']=='falha' for r in resultados)
    log.info('Falhas: %d/%d; auditoria: %s',falhas,len(resultados),pasta_run(referencia,run_id))
    if not aprovado: raise RuntimeError('Mais de 20% dos municípios falharam; indenização bloqueada')
    return run_id
