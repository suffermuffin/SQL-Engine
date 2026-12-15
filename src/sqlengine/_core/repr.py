from collections.abc import Sequence
from html import escape

from sqlengine._config import HTML_LIMIT


def to_html(
        columns : Sequence[str], 
        repr_rows : Sequence[Sequence[object]], 
        limit : int = HTML_LIMIT
    ) -> str:

    tablestyle = "<table style=\"border-collapse: collapse; font-size: 14px;\">"
    colstyle   = "<td style=\"border: 1px solid #555; text-align: center;\">{}</td>"
    cellstyle  = "<td style=\"border: 1px solid #000; text-align: center;\">{}</td>"
    morestyle  = (
        "<td colspan=\"{}\" "
        "style=\"text-align:center;color:#888;"
        "font-style:italic;padding:8px;\">"
        "... more rows ...</td>"
    )
    
    cols = [colstyle.format(escape(col)) for col in columns]
    more = morestyle.format(len(columns))

    html = [
        tablestyle,
            "<thead>",
                "<tr>",
                    *cols,
                "</tr>",
            "</thead>",
        "<tbody>",
    ]

    for row in repr_rows[:limit]:
        values = [cellstyle.format(escape(str(val))) for val in row]
        
        html.extend([
            "<tr>",
                *values,
            "</tr>"
        ])
    
    if len(repr_rows) > limit:
        html.extend([
        "<tr>",
            more,
        "</tr>"
      ])
    
    html.extend([
        "</tbody>",
        "</table>",
    ])

    return "".join(html)

