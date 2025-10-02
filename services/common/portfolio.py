"""Portfolio domain models shared across services."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict


@dataclass
class Position:
    """Represents the aggregated position for a single symbol."""

    symbol: str
    quantity: int = 0
    avg_cost: float = 0.0
    market_value: float = 0.0
    unrealized_pnl: float = 0.0
    realized_pnl: float = 0.0
    strategy: str = "default"
    account_id: str = ""
    user_id: str = ""

    @classmethod
    def empty(
        cls,
        symbol: str,
        *,
        strategy: str = "default",
        account_id: str = "",
        user_id: str = "",
    ) -> "Position":
        """Factory helper that returns an empty position for the symbol."""

        return cls(
            symbol=symbol,
            strategy=strategy,
            account_id=account_id,
            user_id=user_id,
        )

    @property
    def exposure(self) -> float:
        """Alias for the current market value exposure."""

        return self.market_value

    def apply_fill(
        self,
        side: str,
        quantity: int,
        price: float,
        commission: float = 0.0,
    ) -> float:
        """Update the position from a fill and return realized PnL."""

        if quantity <= 0:
            return 0.0

        direction = 1 if side.lower() == "buy" else -1
        remaining_qty = quantity
        realized_pnl = 0.0

        if self.quantity == 0 or self.quantity * direction >= 0:
            total_quantity = abs(self.quantity) + remaining_qty
            weighted_cost = self.avg_cost * abs(self.quantity) + price * remaining_qty
            self.quantity += direction * remaining_qty
            if total_quantity > 0:
                self.avg_cost = weighted_cost / total_quantity
        else:
            existing_qty = abs(self.quantity)
            closing_qty = min(existing_qty, remaining_qty)
            realized_multiplier = 1 if self.quantity > 0 else -1
            realized_pnl += (price - self.avg_cost) * closing_qty * realized_multiplier
            self.quantity += direction * closing_qty
            remaining_qty -= closing_qty

            if self.quantity == 0:
                self.avg_cost = 0.0

            if remaining_qty > 0:
                self.quantity = direction * remaining_qty
                self.avg_cost = price

        self.market_value = abs(self.quantity) * price
        if self.quantity != 0:
            self.unrealized_pnl = (price - self.avg_cost) * self.quantity
        else:
            self.unrealized_pnl = 0.0

        realized_pnl -= commission
        self.realized_pnl += realized_pnl
        return realized_pnl

    @property
    def total_pnl(self) -> float:
        """Return the combined realized + unrealized PnL for the position."""

        return float(self.realized_pnl + self.unrealized_pnl)

    def snapshot(
        self,
        *,
        strategy: str,
        env: str,
        timestamp: datetime | None = None,
    ) -> Dict[str, Any]:
        """Return a ClickHouse-ready snapshot dictionary for the position."""

        ts = timestamp or datetime.now(timezone.utc)
        return {
            "timestamp": ts,
            "symbol": self.symbol,
            "quantity": int(self.quantity),
            "avg_cost": float(self.avg_cost),
            "market_value": float(self.market_value),
            "unrealized_pnl": float(self.unrealized_pnl),
            "realized_pnl": float(self.realized_pnl),
            "total_pnl": float(self.total_pnl),
            "strategy": strategy or self.strategy or "default",
            "account_id": self.account_id,
            "user_id": self.user_id,
            "env": env,
        }


__all__ = ["Position"]
