import math

from iot_pipeline.lineproto import to_line


def test_types_and_ordering():
    line = to_line("m", {"b": "2", "a": "1"}, {"f": 1.5, "i": 3, "s": "x", "ok": True}, 1000)
    assert line == 'm,a=1,b=2 f=1.5,i=3i,s="x",ok=true 1000'


def test_escaping():
    line = to_line("my meas,x", {"site id": "a,b=c"}, {"note": 'say "hi" \\'}, 5)
    assert line == 'my\\ meas\\,x,site\\ id=a\\,b\\=c note="say \\"hi\\" \\\\" 5'


def test_nan_and_empty_tags_are_dropped():
    line = to_line("m", {"empty": "", "none": None}, {"v": math.nan, "w": 2.0}, 1)
    assert line == "m w=2.0 1"
    assert to_line("m", {}, {"v": math.nan, "x": None}, 1) is None
