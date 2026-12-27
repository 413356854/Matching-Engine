package com.exchange.common.money;

import java.math.BigInteger;

/**
 * 价格 × 数量到计价币最小单位金额的换算（撮合规则：以数量为基准）。
 *
 * <p>价格按 {@code 10^-priceScale}、数量按 {@code 10^-baseRawScale} 的整数存储；
 * 计价币金额按 {@code 10^-quoteRawScale} 的整数存储：</p>
 *
 * <pre>
 * amount = price × quantity × 10^quoteRawScale / 10^(priceScale + baseRawScale)
 * </pre>
 *
 * <p>取整规则：</p>
 * <ul>
 *   <li>{@link #floorAmount} 用于撮合成交（以数量为基准向下取整）；金额 floor 为 0 的
 *       数量视为微尘（粉尘），不产生 0 金额成交；</li>
 *   <li>{@link #ceilAmount} 用于下单冻结（多收），保证冻结金额不小于精确金额；</li>
 *   <li>{@link #maxQuantityForBudget} 用于金额驱动的市价买入：给定计价币预算与价格，
 *       返回最多可成交的基础币数量。</li>
 * </ul>
 *
 * <p>热路径先用 {@code long} 运算，只有 {@code price × quantity} 超出 long 的极端输入
 * 才回退到 {@link BigInteger}。结果必须落在 {@code long} 范围内，否则抛出
 * {@link ArithmeticException}。</p>
 */
public final class Amounts {

    private static final BigInteger TEN = BigInteger.TEN;
    private static final int MAX_SCALE = 18;

    /** 10^0 .. 10^18；10^18 仍在 long 范围内。 */
    private static final long[] POW10 = {
            1L,
            10L,
            100L,
            1_000L,
            10_000L,
            100_000L,
            1_000_000L,
            10_000_000L,
            100_000_000L,
            1_000_000_000L,
            10_000_000_000L,
            100_000_000_000L,
            1_000_000_000_000L,
            10_000_000_000_000L,
            100_000_000_000_000L,
            1_000_000_000_000_000L,
            10_000_000_000_000_000L,
            100_000_000_000_000_000L,
            1_000_000_000_000_000_000L
    };

    /**
     * 计算成交金额，按数量基准向下取整。
     *
     * @throws IllegalArgumentException 参数非正或精度越界
     * @throws ArithmeticException      金额超出 long 范围
     */
    public static long floorAmount(long price, long quantity,
                                   int priceScale, int baseRawScale, int quoteRawScale) {
        validate(price, quantity, priceScale, baseRawScale, quoteRawScale);
        return amount(price, quantity, priceScale, baseRawScale, quoteRawScale, false);
    }

    /**
     * 计算冻结金额，向上取整；用于下单冻结，保证冻结金额不小于精确金额。
     *
     * @throws IllegalArgumentException 参数非正或精度越界
     * @throws ArithmeticException      金额超出 long 范围
     */
    public static long ceilAmount(long price, long quantity,
                                  int priceScale, int baseRawScale, int quoteRawScale) {
        validate(price, quantity, priceScale, baseRawScale, quoteRawScale);
        return amount(price, quantity, priceScale, baseRawScale, quoteRawScale, true);
    }

    /**
     * 由累计成交金额与累计成交数量反推成交均价（价格最小单位，向下取整）。
     *
     * <p>与 {@link #floorAmount} 互逆：{@code price = amount × 10^(priceScale +
     * baseRawScale - quoteRawScale) / quantity}，用于委托通知中的累计成交均价；
     * 数量或金额非正时返回 0。</p>
     */
    public static long floorAveragePrice(long amount, long quantity,
                                         int priceScale, int baseRawScale, int quoteRawScale) {
        if (amount <= 0L || quantity <= 0L) {
            return 0L;
        }
        checkScale(priceScale);
        checkScale(baseRawScale);
        checkScale(quoteRawScale);
        int netScale = priceScale + baseRawScale - quoteRawScale;
        try {
            if (netScale >= 0) {
                if (netScale > MAX_SCALE) {
                    throw new ArithmeticException("scale out of long range");
                }
                long numerator = netScale == 0
                        ? amount
                        : Math.multiplyExact(amount, POW10[netScale]);
                return numerator / quantity;
            }
            int shift = -netScale;
            if (shift > MAX_SCALE) {
                throw new ArithmeticException("scale out of long range");
            }
            long denominator = Math.multiplyExact(quantity, POW10[shift]);
            return amount / denominator;
        } catch (ArithmeticException e) {
            return floorAveragePriceWide(amount, quantity, netScale);
        }
    }

    /** {@link #floorAveragePrice} 的 BigInteger 回退路径。 */
    private static long floorAveragePriceWide(long amount, long quantity, int netScale) {
        BigInteger numerator = BigInteger.valueOf(amount);
        BigInteger denominator = BigInteger.valueOf(quantity);
        if (netScale >= 0) {
            numerator = numerator.multiply(TEN.pow(netScale));
        } else {
            denominator = denominator.multiply(TEN.pow(-netScale));
        }
        BigInteger result = numerator.divide(denominator);
        BigInteger longMax = BigInteger.valueOf(Long.MAX_VALUE);
        return result.compareTo(longMax) > 0 ? Long.MAX_VALUE : result.longValueExact();
    }

    /**
     * 给定计价币预算，计算在 {@code price} 价位最多可成交的基础币数量。
     *
     * <p>预算约束按精确金额判断：{@code price × q × 10^quoteRawScale ≤ budget ×
     * 10^(priceScale + baseRawScale)}，返回值保证 {@link #floorAmount} 的成交金额不超过预算；
     * 预算不足以买入一个最小单位时返回 0。</p>
     */
    public static long maxQuantityForBudget(long budget, long price,
                                            int priceScale, int baseRawScale,
                                            int quoteRawScale) {
        if (budget <= 0 || price <= 0) {
            return 0L;
        }
        checkScale(priceScale);
        checkScale(baseRawScale);
        checkScale(quoteRawScale);

        // netScale = quoteRawScale - priceScale - baseRawScale
        int netScale = quoteRawScale - priceScale - baseRawScale;
        try {
            long numerator = budget;
            long denominator = price;
            if (netScale >= 0) {
                if (netScale > MAX_SCALE) {
                    throw new ArithmeticException("scale out of long range");
                }
                denominator = Math.multiplyExact(denominator, POW10[netScale]);
            } else {
                int shift = -netScale;
                if (shift > MAX_SCALE) {
                    throw new ArithmeticException("scale out of long range");
                }
                numerator = Math.multiplyExact(numerator, POW10[shift]);
            }
            return numerator / denominator;
        } catch (ArithmeticException e) {
            return maxQuantityForBudgetWide(budget, price, netScale);
        }
    }

    /** {@link #maxQuantityForBudget} 的 BigInteger 回退路径。 */
    private static long maxQuantityForBudgetWide(long budget, long price, int netScale) {
        BigInteger numerator = BigInteger.valueOf(budget);
        BigInteger denominator = BigInteger.valueOf(price);
        if (netScale >= 0) {
            denominator = denominator.multiply(TEN.pow(netScale));
        } else {
            numerator = numerator.multiply(TEN.pow(-netScale));
        }
        BigInteger maxQuantity = numerator.divide(denominator);
        if (maxQuantity.signum() <= 0) {
            return 0L;
        }
        BigInteger longMax = BigInteger.valueOf(Long.MAX_VALUE);
        return maxQuantity.compareTo(longMax) > 0 ? Long.MAX_VALUE : maxQuantity.longValueExact();
    }

    private static long amount(long price, long quantity,
                               int priceScale, int baseRawScale, int quoteRawScale,
                               boolean ceil) {
        // amount = price × quantity × 10^quoteRawScale / 10^(priceScale + baseRawScale)
        int netScale = quoteRawScale - priceScale - baseRawScale;
        if (netScale >= 0) {
            // 分母为 1，乘积本身是整数，floor / ceil 相同。
            try {
                long raw = Math.multiplyExact(price, quantity);
                if (netScale > MAX_SCALE) {
                    throw new ArithmeticException("scale out of long range");
                }
                return netScale == 0 ? raw : Math.multiplyExact(raw, POW10[netScale]);
            } catch (ArithmeticException e) {
                return amountWide(price, quantity, netScale, ceil);
            }
        }

        try {
            long raw = Math.multiplyExact(price, quantity);
            int divisorScale = -netScale;
            if (divisorScale > MAX_SCALE) {
                throw overflow(price, quantity, priceScale, baseRawScale, quoteRawScale);
            }
            long divisor = POW10[divisorScale];
            long quotient = raw / divisor;
            if (ceil && raw % divisor != 0) {
                quotient = Math.addExact(quotient, 1L);
            }
            return quotient;
        } catch (ArithmeticException e) {
            return amountWide(price, quantity, netScale, ceil);
        }
    }

    /** 极端输入：price × quantity 超出 long，使用 BigInteger 精确计算。 */
    private static long amountWide(long price, long quantity, int netScale, boolean ceil) {
        BigInteger product = BigInteger.valueOf(price).multiply(BigInteger.valueOf(quantity));
        BigInteger result;
        if (netScale >= 0) {
            result = product.multiply(TEN.pow(netScale));
        } else {
            BigInteger divisor = TEN.pow(-netScale);
            BigInteger[] qr = product.divideAndRemainder(divisor);
            result = qr[0];
            if (ceil && qr[1].signum() != 0) {
                result = result.add(BigInteger.ONE);
            }
        }
        try {
            return result.longValueExact();
        } catch (ArithmeticException e) {
            throw overflow(price, quantity, netScale, ceil);
        }
    }

    private static ArithmeticException overflow(long price, long quantity,
                                                 int priceScale, int baseRawScale,
                                                 int quoteRawScale) {
        return new ArithmeticException("amount overflows long: price=" + price
                + ", quantity=" + quantity + ", priceScale=" + priceScale
                + ", baseRawScale=" + baseRawScale + ", quoteRawScale=" + quoteRawScale);
    }

    private static ArithmeticException overflow(long price, long quantity,
                                                 int netScale, boolean ceil) {
        return new ArithmeticException("amount overflows long: price=" + price
                + ", quantity=" + quantity + ", netScale=" + netScale
                + ", ceil=" + ceil);
    }

    private static void validate(long price, long quantity,
                                 int priceScale, int baseRawScale, int quoteRawScale) {
        if (price <= 0) {
            throw new IllegalArgumentException("price must be positive: " + price);
        }
        if (quantity <= 0) {
            throw new IllegalArgumentException("quantity must be positive: " + quantity);
        }
        checkScale(priceScale);
        checkScale(baseRawScale);
        checkScale(quoteRawScale);
    }

    private static void checkScale(int scale) {
        if (scale < 0 || scale > MAX_SCALE) {
            throw new IllegalArgumentException("scale out of range: " + scale);
        }
    }

    private Amounts() {
    }
}
