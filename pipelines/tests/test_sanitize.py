from pipelines.transform.sanitize import clean_plain_text, html_to_text


def test_html_to_text_drops_scripts_and_controls():
    raw = "<p>Hello&nbsp;<b>world</b></p><script>alert(1)</script><style>p{}</style><p>a​b\x07c</p>"
    assert html_to_text(raw) == "Hello world\n\nabc"


def test_html_to_text_handles_double_escaped_html():
    assert html_to_text("&lt;ul&gt;&lt;li&gt;One&lt;/li&gt;&lt;li&gt;Two &amp;amp; three&lt;/li&gt;&lt;/ul&gt;") == "- One\n- Two & three"


def test_clean_plain_text_collapses_blank_lines():
    assert clean_plain_text("a \n \n\n\n b\t c") == "a\n\nb c"
