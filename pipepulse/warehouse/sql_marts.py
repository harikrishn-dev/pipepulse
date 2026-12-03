"""Gold Star-Schema Analytical Marts powered by Advanced SQL (CTEs & Window Functions)."""
from __future__ import annotations

from typing import Dict, List

from pipepulse.warehouse.db import WarehouseDB


DAILY_ROLLING_REVENUE_SQL = """
WITH daily_agg AS (
    SELECT
        order_date,
        COUNT(order_id) AS order_count,
        ROUND(SUM(net_amount), 2) AS daily_revenue,
        ROUND(AVG(net_amount), 2) AS avg_order_value
    FROM fact_orders
    GROUP BY order_date
)
SELECT
    order_date,
    order_count,
    daily_revenue,
    avg_order_value,
    ROUND(
        AVG(daily_revenue) OVER (
            ORDER BY order_date
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
        ),
        2
    ) AS rolling_3d_avg_revenue,
    ROUND(
        SUM(daily_revenue) OVER (
            ORDER BY order_date
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ),
        2
    ) AS cumulative_revenue,
    ROUND(
        daily_revenue - LAG(daily_revenue, 1, daily_revenue) OVER (ORDER BY order_date),
        2
    ) AS day_over_day_delta
FROM daily_agg
ORDER BY order_date ASC;
"""

CATEGORY_RANKING_SQL = """
WITH cat_metrics AS (
    SELECT
        p.category,
        f.region,
        COUNT(f.order_id) AS orders,
        SUM(f.quantity) AS units_sold,
        ROUND(SUM(f.net_amount), 2) AS net_revenue,
        ROUND(SUM(f.discount_amount), 2) AS total_discounts
    FROM fact_orders f
    JOIN dim_products p ON p.product_sku = f.product_sku
    GROUP BY p.category, f.region
),
ranked AS (
    SELECT
        *,
        RANK() OVER (PARTITION BY region ORDER BY net_revenue DESC) AS region_rank,
        ROUND(
            100.0 * net_revenue / NULLIF(SUM(net_revenue) OVER (PARTITION BY region), 0),
            2
        ) AS region_revenue_share_pct
    FROM cat_metrics
)
SELECT *
FROM ranked
WHERE region_rank <= 3
ORDER BY region ASC, region_rank ASC;
"""

CUSTOMER_RFM_SQL = """
WITH customer_stats AS (
    SELECT
        c.customer_id,
        c.customer_tier,
        c.primary_region,
        COUNT(f.order_id) AS frequency,
        ROUND(SUM(f.net_amount), 2) AS monetary_value,
        MAX(f.order_date) AS last_order_date
    FROM dim_customers c
    JOIN fact_orders f ON f.customer_id = c.customer_id
    GROUP BY c.customer_id, c.customer_tier, c.primary_region
),
scored AS (
    SELECT
        *,
        NTILE(4) OVER (ORDER BY monetary_value DESC) AS spend_quartile,
        ROW_NUMBER() OVER (ORDER BY monetary_value DESC) AS spend_rank
    FROM customer_stats
)
SELECT
    customer_id,
    customer_tier,
    primary_region,
    frequency,
    monetary_value,
    last_order_date,
    spend_quartile,
    spend_rank
FROM scored
ORDER BY spend_rank ASC
LIMIT 15;
"""


def get_gold_marts(db: WarehouseDB) -> Dict[str, List[Dict[str, object]]]:
    """Execute Gold Star-Schema CTE & Window Function queries."""
    with db.connect() as conn:
        daily = [dict(r) for r in conn.execute(DAILY_ROLLING_REVENUE_SQL).fetchall()]
        categories = [dict(r) for r in conn.execute(CATEGORY_RANKING_SQL).fetchall()]
        customers = [dict(r) for r in conn.execute(CUSTOMER_RFM_SQL).fetchall()]
    return {
        "daily_rolling_revenue": daily,
        "top_categories_by_region": categories,
        "top_customers_rfm": customers,
    }
