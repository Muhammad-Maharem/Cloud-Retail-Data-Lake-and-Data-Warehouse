{% test funnel_steps_never_grow(model) %}
-- Each funnel step can only keep or lose sessions, never gain them.
select *
from {{ model }}
where reached_products      > sessions
   or reached_product_page  > reached_products
   or reached_cart          > reached_product_page
   or reached_shipping      > reached_cart
   or reached_billing       > reached_shipping
   or orders                > reached_billing
{% endtest %}
