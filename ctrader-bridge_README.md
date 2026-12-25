# cTrader FIX bridge (IC Markets demo 10151658)

Zmienne srodowiskowe w Railway (haslo tylko tutaj):

- FIX_HOST=demo.cfixapi.com
- FIX_PORT=5211
- FIX_SENDER=demo.icmarkets.10151658
- FIX_TARGET=cServer
- FIX_SUBID=QUOTE
- FIX_PASSWORD=<haslo FIX z cTradera: Settings > FIX API > Change password>
- SYMBOL_ID=1   (sprawdz ID EURUSD u brokera; cTrader FIX uzywa numerycznych ID)
- BRIDGE_API_KEY=<wymysl dlugi losowy klucz; ten sam wpiszesz w n8n>

Test: GET https://<adres>.up.railway.app/health oraz /snapshot z naglowkiem X-API-Key.
