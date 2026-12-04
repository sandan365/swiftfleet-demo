"""All locations, identities, menus and prices are fictional."""
import math
from .settings import ZONES


def merchants():
    result = []
    for z, (zone, (lat, lon)) in enumerate(ZONES.items()):
        for i in range(3):
            mid = f"M{z * 3 + i + 1:03d}"
            result.append({"merchant_id": mid, "name": f"Demo {zone} {'Hotel' if i == 0 else 'Kitchen'} {i+1}",
                           "kind": "hotel_restaurant" if i == 0 else "restaurant", "zone": zone,
                           "lat": lat + (i-1)*.004, "lon": lon + (i-1)*.005,
                           "sale_discount_pct": [20, 25, 30][i]})
    return result


def menus():
    return [{"menu_id": f"{m['merchant_id']}-{i+1}", "merchant_id": m["merchant_id"],
             "item": item, "list_price_cents": price}
            for m in merchants() for i, (item, price) in enumerate([
                ("Vegetable bowl", 1190), ("Pasta plate", 1490), ("Lunch combo", 1790)])]


def haversine(lat1, lon1, lat2, lon2):
    a, b = math.radians(lat1), math.radians(lat2)
    dlat, dlon = b-a, math.radians(lon2-lon1)
    return 6371 * 2 * math.asin(min(1, math.sqrt(math.sin(dlat/2)**2 +
                                 math.cos(a)*math.cos(b)*math.sin(dlon/2)**2)))


def quote(request, sale=True):
    if request["service"] == "ride":
        base = 350 + round(request["distance_km"] * 180)
        pct = 15 if sale else 0
    else:
        merchant = next((m for m in merchants() if m["merchant_id"] == request.get("merchant_id")), None)
        menu = next((m for m in menus() if m["menu_id"] == request.get("menu_id")), None)
        if not merchant or not menu or menu["merchant_id"] != merchant["merchant_id"]:
            raise ValueError("Choose a menu belonging to the merchant")
        if merchant["zone"] != request["zone"]:
            raise ValueError("Food must come from a merchant in the selected nearby zone")
        base = menu["list_price_cents"] * request.get("quantity", 1)
        pct = merchant["sale_discount_pct"] if sale else 0
    # Integer cents and explicit half-up rounding; no floating-point money.
    discount = (base * pct + 50) // 100
    return {"currency": "EUR", "list_price_cents": base, "discount_pct": pct,
            "discount_cents": discount, "payable_cents": base-discount}
