from datetime import date,datetime,timezone
from decimal import Decimal
import pytest

from backend.jobs.audit_bsale_sales import fetch_headers,inventory,compare,Header
from backend.services.bsale_raw.core.snapshot import SnapshotValidationError

DAY=date(2026,11,30)
TS=int(datetime(2026,11,30,tzinfo=timezone.utc).timestamp())

def doc(id,state=0,office=1,kind=6,emission=TS,amount=1000):
    return {"id":id,"state":state,"office":{"id":office},"document_type":{"id":kind},
            "emissionDate":emission,"client":{"id":12},"totalAmount":amount}

class Client:
    def __init__(self,rows,default_active=False):
        self.rows=rows
        self.default_active=default_active
        self.calls=[]
    def get_json(self,url,params):
        self.calls.append((url,dict(params)))
        if "state" in params:
            rows=[x for x in self.rows if x["state"]==params["state"]]
        elif self.default_active:
            rows=[x for x in self.rows if x["state"]==0]
        else:
            rows=self.rows
        offset=params["offset"]
        return {"count":len(rows),"items":rows[offset:offset+params["limit"]]}

def test_inventory_paginates_and_explicitly_includes_cancelled():
    client=Client([doc(i) for i in range(1,54)]+[doc(100,1)],default_active=True)
    headers,counts=inventory(client,DAY,6)
    assert len(headers)==54
    assert counts=={"unfiltered":53,"state_0":53,"state_1":1,"not_in_unfiltered":1}
    assert any(p["offset"]==50 for _,p in client.calls)
    assert all(p["officeid"]==1 and p["documenttypeid"]==6 for _,p in client.calls)
    assert all(p["emissiondaterange"]==f"[{TS},{TS+86399}]" for _,p in client.calls)

@pytest.mark.parametrize("rows",[[doc(1),doc(1)],[doc(1,office=4)],[doc(1,kind=1)],
                                 [doc(1,emission=TS+86400)],[doc(1,state=2)]])
def test_rejects_duplicates_and_wrong_scope(rows):
    with pytest.raises(SnapshotValidationError):
        fetch_headers(Client(rows),DAY,6)

def test_rejects_truncated_pagination():
    class Truncated:
        def get_json(self,url,params):
            return {"count":3,"items":[doc(1)] if params["offset"]==0 else []}
    with pytest.raises(SnapshotValidationError):
        fetch_headers(Truncated(),DAY,6)

def test_rejects_changed_page_count():
    class Drift:
        def get_json(self,url,params):
            return {"count":2 if params["offset"]==0 else 3,"items":[doc(params["offset"]+1)]}
    with pytest.raises(SnapshotValidationError):
        fetch_headers(Drift(),DAY,6)

def test_comparison_does_not_confuse_equal_counts_with_equal_ids():
    a={1:Header(1,0,12,Decimal("1000")),2:Header(2,0,12,Decimal("1000"))}
    b={2:Header(2,1,13,Decimal("999")),3:Header(3,0,12,Decimal("1000"))}
    result=compare(a,b)
    assert result["missing"]["sample_ids"]==[1]
    assert result["extra"]["sample_ids"]==[3]
    assert result["state_mismatch"]["count"]==1
    assert result["client_mismatch"]["count"]==1
    assert result["amount_mismatch"]["count"]==1
    assert not result["exact_header_match"]
    assert compare(a,a)["exact_header_match"]
