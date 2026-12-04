from typing import Literal
from pydantic import BaseModel, Field, model_validator


class Order(BaseModel):
    service: Literal["food", "ride"]
    zone: Literal["Mitte", "Kreuzberg", "Neukolln", "Charlottenburg"]
    customer_id: str = Field(min_length=1, max_length=40, pattern=r"^[A-Za-z0-9_-]+$")
    vehicle: Literal["bike", "scooter", "car", "walk"]
    distance_km: float = Field(ge=.2, le=40, allow_inf_nan=False)
    traffic_index: float = Field(ge=0, le=1, allow_inf_nan=False)
    merchant_id: str | None = Field(default=None, max_length=20)
    menu_id: str | None = Field(default=None, max_length=25)
    quantity: int = Field(default=1, ge=1, le=5)

    @model_validator(mode="after")
    def check_food(self):
        if self.service == "food" and (not self.merchant_id or not self.menu_id):
            raise ValueError("Food requires merchant_id and menu_id")
        if self.service == "ride" and self.vehicle != "car":
            raise ValueError("Ride demo supports car rides")
        if self.service == "ride" and (self.merchant_id or self.menu_id or self.quantity != 1):
            raise ValueError("Rides have no menu or quantity")
        return self


class Controls(BaseModel):
    workers: int | None = Field(default=None, ge=1, le=4)
    worker_delay_ms: int | None = Field(default=None, ge=20, le=3000)
    paused: bool | None = None
    rate_limit_rps: int | None = Field(default=None, ge=5, le=60)
    max_pending: int | None = Field(default=None, ge=10, le=300)
    sale_enabled: bool | None = None
