"""Regras e persistência independentes do Prefect, para testes unitários."""
import csv
import json
import math
import os
import tempfile
import unicodedata
from datetime import date, timedelta
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from uuid import UUID


def normalizar(texto):
    return ''.join(c for c in unicodedata.normalize('NFKD', texto.strip().lower()) if not unicodedata.combining(c)).replace(' ', '_').replace('-', '_')


def numero(v):
    n = float(str(v).strip().replace(',', '.'))
    if not math.isfinite(n):
        raise ValueError('Número não finito')
    return n


def ler_carteira(path):
    with open(path, encoding='utf-8-sig', newline='') as f:
        dialect = csv.Sniffer().sniff(f.read(4096), delimiters=',;')
        f.seek(0)
        rows = list(csv.DictReader(f, dialect=dialect))
    aliases = {'municipio': ('municipio', 'cidade'), 'latitude': ('latitude','lat'),
               'longitude': ('longitude','lon','lng'), 'cultura': ('cultura',),
               'limite_chuva': ('limite_chuva','limite_chuva_mm','limite_mm','limite','limite_chuva_(mm)'),
               'valor_segurado': ('valor_segurado','valor_segurado_rs','valor_segurado_(r$)'),
               'fator': ('fator','fator_indenizacao','fator_de_indenizacao')}
    apolices, municipios = [], {}
    ids = set()
    for i, raw in enumerate(rows, 1):
        row = {normalizar(k): v for k,v in raw.items() if k is not None}
        def get(field):
            for alias in aliases[field]:
                if alias in row and row[alias] not in (None,''):
                    return row[alias]
            raise ValueError(f'Linha {i}: coluna obrigatória ausente: {field}')
        m = get('municipio').strip()
        chave = normalizar(m)
        lat, lon = numero(get('latitude')), numero(get('longitude'))
        limite, valor, fator = (numero(get(k)) for k in ('limite_chuva','valor_segurado','fator'))
        if not m or not (-90 <= lat <= 90 and -180 <= lon <= 180) or min(limite,valor,fator)<0:
            raise ValueError(f'Linha {i}: dados inválidos')
        id_ = next((row[k] for k in ('id_apolice','apolice_id','apolice','id') if row.get(k)), f'linha-{i}')
        if id_ in ids: raise ValueError(f'Apólice duplicada: {id_}')
        ids.add(id_)
        if chave in municipios and (municipios[chave]['latitude'],municipios[chave]['longitude']) != (lat,lon):
            raise ValueError(f'Coordenadas divergentes para {m}; conferir carteira')
        municipios[chave] = dict(chave=chave, municipio=m, latitude=lat, longitude=lon)
        apolices.append(dict(id_apolice=id_, chave=chave, municipio=m, cultura=get('cultura'), limite_chuva=limite, valor_segurado=valor, fator=fator))
    if not apolices: raise ValueError('Carteira vazia')
    return apolices, list(municipios.values())


def resumo_meteo(payload, referencia):
    d = date.fromisoformat(referencia)
    daily = payload['daily']
    dates, values = daily['time'], daily['precipitation_sum']
    if len(dates)!=len(values) or len(set(dates))!=len(dates): raise ValueError('Série diária inválida')
    by_day = dict(zip(dates,values))
    def soma(offsets):
        nums = [numero(by_day[(d+timedelta(days=i)).isoformat()]) for i in offsets]
        if any(n<0 for n in nums): raise ValueError('Precipitação negativa')
        return round(sum(nums), 4)
    return soma(range(-30,0)), soma(range(0,7)), numero(payload['current']['temperature_2m'])


def qualidade(t1,t2):
    return 'suspeito' if abs(Decimal(str(t1))-Decimal(str(t2)))>3 else 'ok'


def coleta_aprovada(falhas,total):
    return total>0 and falhas*5<=total


def decidir(apolice, clima):
    out = dict(apolice, status_clima=clima['status'], chuva_30d=clima.get('chuva_30d'), previsao_7d=clima.get('previsao_7d'), indenizacao=0.0)
    if clima['status']!='ok':
        out['decisao']='conferencia_manual'
        out['motivo']=clima.get('motivo',clima['status'])
        return out
    chuva, limite, previsao = (Decimal(str(x)) for x in (clima['chuva_30d'],apolice['limite_chuva'],clima['previsao_7d']))
    if chuva<limite:
        out['decisao']='indenizacao'
        out['indenizacao']=float((Decimal(str(apolice['valor_segurado']))*Decimal(str(apolice['fator']))).quantize(Decimal('0.01'),rounding=ROUND_HALF_UP))
    elif chuva<=Decimal('1.2')*limite and previsao<5:
        out['decisao']='alerta'
    else: out['decisao']='sem_acao'
    return out


def pasta_run(referencia, run_id):
    return Path(os.getenv('AUDIT_DIR','data'))/date.fromisoformat(referencia).isoformat()/str(UUID(str(run_id)))


def gravar_json(path, obj):
    path=Path(path); path.parent.mkdir(parents=True,exist_ok=True)
    fd,tmp=tempfile.mkstemp(dir=path.parent,prefix='.tmp-')
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as f: json.dump(obj,f,ensure_ascii=False,indent=2,allow_nan=False)
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)
