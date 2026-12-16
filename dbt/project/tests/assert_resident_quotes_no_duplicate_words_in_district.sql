-- No district shows the same words twice, counting real and synthetic quotes
-- together and ignoring case, spacing and punctuation.
select l.district_id, {{ resident_quote_text_key("q.quote") }} as text_key
from {{ ref("gp_api_resident_quote_districts") }} as l
inner join {{ ref("gp_api_resident_quotes") }} as q on q.quote_id = l.quote_id
group by all
having count(*) > 1
