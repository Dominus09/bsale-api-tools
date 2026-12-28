from datetime import date,datetime,timezone
from decimal import Decimal
import copy
import pytest

from backend.jobs.audit_bsale_sales import parse_header
from backend.jobs.probe_bsale_sales import get_bundle,compare_details,API
from backend.services.bsale_raw.core.snapshot import SnapshotValidationError
from backend.tests.bsale_raw.test_bsale_raw_document_point import header,detail,reference,seller,attribute

DAY=date(2026,11,30)
TS=int(datetime(2026,11,30,tzinfo=timezone.utc).timestamp())
ID=12345

class Client:
    def __init__(self,kind,*,duplicate_tax=False,drift=False):
        self.header=header(doc=ID,type_id=kind,emissionDate=TS)
        self.header["document_taxes"]={"href":f"{API}/documents/{ID}/document_taxes.json"}
        tax={"id":99,"href":f"{API}/documents/{ID}/document_taxes/99.json",
             "tax":{"id":1},"totalAmount":190,"exemptAmount":0}
        self.children={"details":[detail(i,201,doc=ID) for i in range(1,54)],
                       "references":[reference(1,doc=ID)],"sellers":[seller(77),seller(78)],
                       "attributes":[attribute(1)],"document_taxes":[tax,tax] if duplicate_tax else [tax]}
        self.reads=0;self.drift=drift
    def get_json(self,url,params=None):
        if url==f"{API}/documents/{ID}.json":
            self.reads+=1
            value=copy.deepcopy(self.header)
            if self.drift and self.reads>1:value["totalAmount"]=999
            return value
        key=url.split("/")[-1].removesuffix(".json")
        rows=self.children[key];offset=params["offset"]
        return {"count":len(rows),"items":rows[offset:offset+params["limit"]]}

@pytest.mark.parametrize("kind",[1,6,9,10,25])
def test_sales_bundle(kind):
    c=Client(kind);expected=parse_header(c.header,day=DAY,document_type=kind)
    bundle,taxes=get_bundle(c,DAY,kind,expected)
    assert bundle.document_type_id==kind
    assert bundle.office_id==1
    assert len(bundle.details)==53
    assert len(bundle.sellers)==2
    assert len(bundle.references)==len(bundle.attributes)==len(taxes)==1
    assert c.reads==2

@pytest.mark.parametrize("flags",[{"duplicate_tax":True},{"drift":True}])
def test_invalid_bundle(flags):
    c=Client(6,**flags);expected=parse_header(c.header,day=DAY,document_type=6)
    with pytest.raises(SnapshotValidationError):get_bundle(c,DAY,6,expected)

def test_detail_comparison_reports_same_count_different_ids_and_values():
    a={1:(12,*([Decimal(1)]*8)),2:(12,*([Decimal(1)]*8))}
    b={2:(12,Decimal(2),*([Decimal(1)]*7)),3:a[1]}
    result=compare_details(a,b)
    assert result["missing"]==result["extra"]==1
    assert result["field_differences"]["quantity"]==1
    assert not result["match"]
    assert compare_details(a,a)["match"]


def test_header_drift_reports_names_not_values():
    from backend.jobs.probe_bsale_sales import HeaderChangedDuringFetch
    before={"totalAmount":100,"urlPdf":"https://secret.example/a","private_value":"secret-a","state":0}
    after={"totalAmount":101,"urlPdf":"https://secret.example/b","private_value":"secret-b","state":0}
    exc=HeaderChangedDuringFetch(before,after)
    assert exc.fields==("totalAmount","urlPdf")
    assert exc.other_count==1
    assert "secret" not in str(exc) and "secret" not in exc.safe_fields
    assert HeaderChangedDuringFetch({"totalAmount":1},{"totalAmount":1.0}).fields==("totalAmount",)


def test_probe_still_rejects_all_header_drift():
    from backend.jobs.probe_bsale_sales import HeaderChangedDuringFetch
    c=Client(6,drift=True)
    expected=parse_header(c.header,day=DAY,document_type=6)
    with pytest.raises(HeaderChangedDuringFetch) as exc:
        get_bundle(c,DAY,6,expected)
    assert exc.value.fields==("totalAmount",)
    assert c.reads==2


@pytest.mark.parametrize("key", ["Signature", "X-Amz-Signature", "X-Goog-Signature"])
def test_xml_signature_rotation_preserves_raw_header(key):
    c = Client(6)
    c.header["urlXml"] = f"https://files.example/a.xml?id=1&{key}=old&Expires=11"
    original = c.get_json
    def rotating(url, params=None):
        value = original(url, params)
        if c.reads == 2:
            value["urlXml"] = f"https://files.example/a.xml?id=1&{key}=new&Expires=12"
        return value
    c.get_json = rotating
    expected = parse_header(c.header, day=DAY, document_type=6)
    bundle, _ = get_bundle(c, DAY, 6, expected)
    assert bundle.header == c.header
    assert c.reads == 2


@pytest.mark.parametrize("change", [
    {"urlXml": None}, {"urlXml": "https://files.example/b.xml?id=1&Signature=y"},
    {"urlXml": "https://other.example/a.xml?id=1&Signature=y"},
    {"urlXml": "https://files.example/a.xml?id=2&Signature=y"},
    {"urlXml": "https://files.example/a.xml?id=1"},
    {"urlXml": "http://files.example/a.xml?id=1&Signature=y"},
    {"state": 1}, {"taxAmount": 2}, {"totalAmount": 2}, {"ted": "changed"},
    {"unknown": True}, {"client": {"id": 2}}, {"urlPdf": "other"}
])
def test_xml_exception_never_masks_other_changes(change):
    from backend.jobs.probe_bsale_sales import _same_sales_header
    before = {"urlXml": "https://files.example/a.xml?id=1&Signature=x", "state": 0}
    after = {**before, "urlXml": "https://files.example/a.xml?id=1&Signature=y", **change}
    assert not _same_sales_header(before, after)
