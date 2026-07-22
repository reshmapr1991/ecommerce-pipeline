import pandas as pd
import os

DATA_DIR = r"C:\Users\Public\PycharmProjects\ecommerce_pipeline\data\processed"

def generate_report():
    # read processed files
    revenue  = pd.read_csv(f"{DATA_DIR}/revenue_by_category.csv")
    monthly  = pd.read_csv(f"{DATA_DIR}/monthly_revenue.csv")
    states   = pd.read_csv(f"{DATA_DIR}/state_analysis.csv")

    print("="*55)
    print("       OLIST E-COMMERCE ANALYTICS REPORT")
    print("="*55)

    # overall stats
    total_revenue = states["total_revenue"].sum()
    total_orders  = states["total_orders"].sum()
    avg_order     = total_revenue / total_orders

    print(f"\n📊 OVERALL PERFORMANCE:")
    print(f"   Total Revenue : R$ {total_revenue:,.2f}")
    print(f"   Total Orders  : {total_orders:,}")
    print(f"   Avg Order Value: R$ {avg_order:,.2f}")

    print(f"\n🏆 TOP 5 CATEGORIES BY REVENUE:")
    print("-"*55)
    for _, row in revenue.head(5).iterrows():
        print(f"   {row['product_category_name']:<30} R$ {row['total_revenue']:>10,.2f}")

    print(f"\n🗺️  TOP 5 STATES BY REVENUE:")
    print("-"*55)
    for _, row in states.head(5).iterrows():
        print(f"   {row['customer_state']:<10} {row['total_orders']:>8,} orders   R$ {row['total_revenue']:>12,.2f}")

    print(f"\n📈 MONTHLY REVENUE TREND:")
    print("-"*55)
    for _, row in monthly.iterrows():
        bar_length = int(row["monthly_revenue"] / 50000)
        bar = "█" * min(bar_length, 30)
        print(f"   {int(row['year'])}-{int(row['month']):02d}  {bar} R${row['monthly_revenue']:>12,.2f}")

    print(f"\n💡 KEY INSIGHTS:")
    print("-"*55)
    top_category = revenue.iloc[0]["product_category_name"]
    top_state    = states.iloc[0]["customer_state"]
    best_month   = monthly.loc[monthly["monthly_revenue"].idxmax()]
    print(f"   ✅ Top category  : {top_category}")
    print(f"   ✅ Top state     : {top_state}")
    print(f"   ✅ Best month    : {int(best_month['year'])}-{int(best_month['month']):02d}")
    print(f"   ✅ Peak revenue  : R$ {best_month['monthly_revenue']:,.2f}")
    print("="*55)

if __name__ == "__main__":
    generate_report()