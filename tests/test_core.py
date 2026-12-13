import unittest
from datetime import date,timedelta
from pathlib import Path
import os
from flows.core import decidir, qualidade, coleta_aprovada, resumo_meteo, ler_carteira

class CoreTests(unittest.TestCase):
    def setUp(self):
        self.a=dict(limite_chuva=100,valor_segurado=1000,fator=.5)
    def decision(self,chuva,prev,status='ok'):
        return decidir(self.a,dict(status=status,chuva_30d=chuva,previsao_7d=prev))
    def test_indenizacao(self):
        self.assertEqual(self.decision(99,20)['indenizacao'],500)
    def test_limites_alerta(self):
        for chuva in (100,120): self.assertEqual(self.decision(chuva,4.99)['decisao'],'alerta')
        self.assertEqual(self.decision(120.01,4)['decisao'],'sem_acao')
        self.assertEqual(self.decision(100,5)['decisao'],'sem_acao')
    def test_manual_prevalece(self):
        for s in ('falha','suspeito'):
            self.assertEqual(self.decision(0,0,s)['decisao'],'conferencia_manual')
            self.assertEqual(self.decision(0,0,s)['indenizacao'],0)
    def test_temperatura(self):
        self.assertEqual(qualidade(20,23),'ok')
        self.assertEqual(qualidade(20,23.01),'suspeito')
    def test_falhas(self):
        self.assertTrue(coleta_aprovada(1,5))
        self.assertFalse(coleta_aprovada(2,5))
        self.assertFalse(coleta_aprovada(0,0))
    def test_janelas(self):
        d=date(2026,12,13)
        p=dict(daily=dict(time=[(d+timedelta(days=i)).isoformat() for i in range(-30,7)],precipitation_sum=[1]*30+[2]*7),current=dict(temperature_2m=25))
        self.assertEqual(resumo_meteo(p,d.isoformat()),(30,14,25))
        p['daily']['precipitation_sum'][0]=None
        with self.assertRaises(ValueError): resumo_meteo(p,d.isoformat())
    def test_deduplicacao(self):
        a,m=ler_carteira(os.getenv('CARTEIRA_PATH',str(Path(__file__).parents[1]/'carteira.csv')))
        self.assertLess(len(m),len(a))

if __name__=='__main__': unittest.main()
