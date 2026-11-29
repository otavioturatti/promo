import app.scraper as scraper
from app.config import NICHE_BY_KEY
from app.logger import OpLogger


def test_with_page_pagina1_intacta_e_pagina2_preserva_fragmento():
    base = "https://www.mercadolivre.com.br/ofertas?category=MLB1574#filter_applied=category"
    assert scraper._with_page(base, 1) == base            # page<=1 não mexe
    out = scraper._with_page(base, 2)
    assert "page=2" in out
    assert out.endswith("#filter_applied=category")       # fragmento preservado
    assert "category=MLB1574" in out


def test_scrape_category_pagina_e_para_na_vazia(monkeypatch):
    chamadas = []

    def fake_page(url, log, min_discount):
        chamadas.append(url)
        n = len(chamadas)
        if n == 1:
            return ([{"id_produto": "MLB1"}], 48)
        if n == 2:
            return ([{"id_produto": "MLB2"}], 48)
        return ([], 0)            # página 3 vazia → deve parar aqui

    monkeypatch.setattr(scraper, "_scrape_page", fake_page)
    log = OpLogger("scraper")
    out = scraper.scrape_category("http://x?category=MLB1", log, 30, max_pages=5)

    assert [p["id_produto"] for p in out] == ["MLB1", "MLB2"]
    assert len(chamadas) == 3     # parou na vazia, não foi até a 4/5


def test_scrape_category_default_uma_pagina(monkeypatch):
    chamadas = []

    def fake_page(url, log, min_discount):
        chamadas.append(url)
        return ([{"id_produto": "MLB1"}], 48)

    monkeypatch.setattr(scraper, "_scrape_page", fake_page)
    out = scraper.scrape_category("http://x?category=MLB1", OpLogger("scraper"), 30)

    assert len(chamadas) == 1     # max_pages=1 (default) = comportamento antigo
    assert [p["id_produto"] for p in out] == ["MLB1"]


def test_parse_price_element_novo_html_ml():
    """ML (2026-07) removeu o 'Agora:'; preço atual vem em .poly-price__current."""
    from bs4 import BeautifulSoup
    html = '''<div class="poly-component__price">
      <div class="poly-price__labels">
        <span class="polylabel-pill">56% OFF</span>
        <s aria-label="Antes: 1855 reais">R$1.855</s>
      </div>
      <div class="poly-price__current">
        <span aria-label="806 reais com 65 centavos">R$806,65</span>
      </div>
    </div>'''
    el = BeautifulSoup(html, "html.parser").select_one("div.poly-component__price")
    p = scraper.parse_price_element(el)
    assert p is not None
    assert p["desconto_pct"] == 56
    assert "1.855" in p["original"]
    assert "806" in p["desconto_valor"]


def test_parse_price_element_sem_desconto_retorna_none():
    from bs4 import BeautifulSoup
    html = '<div class="poly-component__price"><div class="poly-price__current">' \
           '<span aria-label="99 reais">R$99</span></div></div>'
    el = BeautifulSoup(html, "html.parser").select_one("div.poly-component__price")
    assert scraper.parse_price_element(el) is None      # sem "Antes:" (sem desconto)


def test_extract_social_com_e_sem_badge():
    import json
    from bs4 import BeautifulSoup
    html = '''<div class="poly-card__content">
        <span class="poly-component__highlight">MAIS VENDIDO</span>
        <span class="poly-reviews__rating">4.9</span>
        <span class="poly-reviews__total">(49256)</span></div>'''
    card = BeautifulSoup(html, "html.parser").select_one("div.poly-card__content")
    d = json.loads(scraper._extract_social(card))
    assert d["badge"] == "MAIS VENDIDO"
    assert d["rating"] == "4.9"
    assert d["reviews"] == 49256

    vazio = BeautifulSoup('<div class="poly-card__content"></div>',
                          "html.parser").select_one("div.poly-card__content")
    assert scraper._extract_social(vazio) is None


def test_rating_from_social():
    import json
    assert scraper._rating_from_social(json.dumps({"rating": "4.1"})) == 4.1
    assert scraper._rating_from_social(json.dumps({"rating": "4,9"})) == 4.9
    assert scraper._rating_from_social(json.dumps({"rating": None})) is None
    assert scraper._rating_from_social(None) is None
    assert scraper.MIN_RATING == 4.2


def test_config_scrape_max_pages():
    assert NICHE_BY_KEY["geral"].scrape_max_pages == 3
    assert NICHE_BY_KEY["carros"].scrape_max_pages == 3


def test_contador_vazio_isolado_por_nicho():
    scraper._consecutive_empty.clear()
    assert scraper._register_empty_round("geral") == 1
    assert scraper._register_empty_round("geral") == 2
    assert scraper._register_empty_round("carros") == 1  # isolado do geral


def test_register_success_zera_apenas_o_nicho():
    scraper._consecutive_empty.clear()
    scraper._register_empty_round("geral")
    scraper._register_empty_round("carros")
    scraper._register_success("geral")
    assert scraper._consecutive_empty["geral"] == 0
    assert scraper._consecutive_empty["carros"] == 1  # carros intacto


# ── Verificação de conta do Mercado Livre (desde ~22/11/2026) ──────────────────────────────────────────────
# A página de ofertas, aberta sem login, redireciona para /gz/account-verification (200, sem nenhum card).

class _Resp:
    def __init__(self, url, text="<html></html>", status=200):
        self.url, self.text, self.status_code = url, text, status
        self.content = text.encode()

    def raise_for_status(self):
        pass


def _fake_get(capturados, resp):
    def get(url, headers=None, timeout=None):
        capturados.append(headers or {})
        return resp
    return get


def test_busca_manda_os_cookies_da_sessao_do_ml(monkeypatch):
    capturados = []
    monkeypatch.setattr(scraper, "ML_COOKIES", "ssid=abc; orguseridp=1")
    monkeypatch.setattr(scraper.requests, "get", _fake_get(capturados, _Resp("https://www.mercadolivre.com.br/ofertas")))
    scraper._scrape_page("https://www.mercadolivre.com.br/ofertas?category=MLB1", OpLogger("scraper"), 30)
    assert capturados[0]["cookie"] == "ssid=abc; orguseridp=1"
    assert capturados[0]["User-Agent"] == scraper.HEADERS["User-Agent"]


def test_busca_sem_cookies_nao_manda_cabecalho_vazio(monkeypatch):
    capturados = []
    monkeypatch.setattr(scraper, "ML_COOKIES", "")
    monkeypatch.setattr(scraper.requests, "get", _fake_get(capturados, _Resp("https://www.mercadolivre.com.br/ofertas")))
    scraper._scrape_page("https://www.mercadolivre.com.br/ofertas?category=MLB1", OpLogger("scraper"), 30)
    assert "cookie" not in capturados[0]


def test_tela_de_verificacao_de_conta_vira_erro_claro(monkeypatch):
    registros = []
    log = OpLogger("scraper")
    monkeypatch.setattr(log, "error", lambda stage, msg, **kw: registros.append((stage, msg)))
    monkeypatch.setattr(scraper, "ML_COOKIES", "")
    parede = _Resp("https://www.mercadolivre.com.br/gz/account-verification?go=https%3A%2F%2Fwww.mercadolivre.com.br%2Fofertas")
    monkeypatch.setattr(scraper.requests, "get", _fake_get([], parede))
    assert scraper._scrape_page("https://www.mercadolivre.com.br/ofertas?category=MLB1", log, 30) == ([], 0)
    assert any("verificação de conta" in msg and "ML_COOKIES" in msg for _, msg in registros)


def test_pagina_sem_nenhuma_oferta_registra_titulo_e_endereco(monkeypatch):
    avisos = []
    log = OpLogger("scraper")
    monkeypatch.setattr(log, "warning", lambda stage, msg, **kw: avisos.append((stage, msg, kw)))
    monkeypatch.setattr(scraper, "ML_COOKIES", "ssid=abc")
    pagina = _Resp("https://www.mercadolivre.com.br/ofertas?category=MLB1",
                   "<html><head><title>Ofertas do dia | Mercado Livre</title></head><body><div class='x'></div></body></html>")
    monkeypatch.setattr(scraper.requests, "get", _fake_get([], pagina))
    assert scraper._scrape_page("https://www.mercadolivre.com.br/ofertas?category=MLB1", log, 30) == ([], 0)
    [(stage, msg, kw)] = [a for a in avisos if a[0] == "parse"]
    assert "Ofertas do dia | Mercado Livre" in msg
    assert kw["final_url"] == "https://www.mercadolivre.com.br/ofertas?category=MLB1"
