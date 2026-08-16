//! Decimal 字符串格式与 Python `str(Decimal)` 的对齐测试。
//!
//! OMS 发给策略端的 executed_val / unfilled_amount 是字符串，策略端用
//! `Decimal(data['executed_val'])` 解析。数值虽能解析，但 scale（尾随零位数）
//! 若与 Python 不一致，会导致成交统计与日志对比出现尾差。
//!
//! 期望值全部由 CPython 现场生成：
//! ```python
//! from decimal import Decimal
//! print(Decimal("0.003320") * Decimal("60169"))   # 199.761080
//! ```
//!
//! Python Decimal 乘法的 scale = 两个操作数 scale 之和；
//! 减法的 scale = 两者 scale 的较大值。rust_decimal 行为需与此一致。

use std::str::FromStr;

use rust_decimal::Decimal;

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}

/// 乘法：scale 相加。对应 exchange_handler 里
/// `executed_val = executed_size * avg_price`
#[test]
fn multiplication_scale_matches_python() {
    // (executed_size, avg_price, Python str(Decimal) 输出)
    let cases = [
        // Bybit BTCUSDT 真实成交：scale 6 + 0 = 6
        ("0.003320", "60169", "199.761080"),
        // KuCoin avg_price = -1 的场景（实际不会走乘法，但验证行为）
        ("5", "-1", "-5"),
        // scale 3 + 0 = 3，尾随零必须保留
        ("0.001", "60000", "60.000"),
        ("1", "0.5", "0.5"),
        // scale 1 + 0 = 1
        ("2.5", "4", "10.0"),
        ("0.00001", "71171.9", "0.711719"),
        ("3", "322.87", "968.61"),
        ("0", "60000", "0"),
    ];

    for (a, b, want) in cases {
        let got = (d(a) * d(b)).to_string();
        assert_eq!(got, want, "{} * {} — Python 输出 {}", a, b, want);
    }
}

/// 减法：scale 取较大者。对应
/// `unfilled_amount = size - executed_size`
#[test]
fn subtraction_scale_matches_python() {
    let cases = [
        // 全部成交后 unfilled 是 "0.000000" 而非 "0"
        ("0.003320", "0.003320", "0.000000"),
        ("1.0", "0.5", "0.5"),
        ("5", "5", "0"),
        ("0.00002", "0.00001", "0.00001"),
    ];

    for (a, b, want) in cases {
        let got = (d(a) - d(b)).to_string();
        assert_eq!(got, want, "{} - {} — Python 输出 {}", a, b, want);
    }
}

/// 尾随零携带「精度」信息，策略端日志比对依赖它，不能被规范化掉
#[test]
fn trailing_zeros_are_preserved() {
    assert_eq!(d("0.003320").to_string(), "0.003320");
    assert_eq!(d("60.000").to_string(), "60.000");
    assert_eq!(d("10.0").to_string(), "10.0");
    // 与 Python 一致：Decimal("0.003320") 不会变成 0.00332
    assert_ne!(d("0.003320").to_string(), "0.00332");
}

/// 交易所返回的价格字符串必须原样往返，不能被浮点中转改写
#[test]
fn exchange_price_strings_roundtrip_exactly() {
    for s in [
        "60261.55",
        "0.003320",
        "199.76108000",
        "71171.9",
        "0.00000332",
        "118048.07",
        "-817395.35796",
    ] {
        assert_eq!(d(s).to_string(), s, "价格 {} 必须原样保留", s);
    }
}

/// KuCoin fut 的 avg_price = filledValue / (filledSize * unit)
///
/// 除法结果由 format(float, 'f') 输出为 6 位小数，
/// 对应 client.py:579 的 `format(float(...), 'f')`
#[test]
fn kucoin_avg_price_division() {
    // client.py:560-563 注释里的真实样本
    let filled_value = d("416.9895");
    let filled_size = d("5");
    let unit = d("0.001");
    let avg = filled_value / (filled_size * unit);
    // 416.9895 / 0.005 = 83397.9
    assert_eq!(format!("{:.6}", avg), "83397.900000");
}

/// 除不尽时不应 panic，且保持足够精度
#[test]
fn non_terminating_division_is_safe() {
    let avg = d("1") / d("3");
    let s = avg.to_string();
    assert!(s.starts_with("0.333333"), "got {}", s);
}

/// 大额与小额混算不溢出（rust_decimal 是 96 位定点）
#[test]
fn large_and_small_values_do_not_overflow() {
    // Python: Decimal("118048.07") * Decimal("0.00000332") == 0.3919195924
    let big = d("118048.07");
    let small = d("0.00000332");
    let product = big * small;
    assert_eq!(product.to_string(), "0.3919195924");

    // 累加大量成交额也不应出问题
    // Python: sum of 1000 * Decimal("199.761080") == 199761.080000
    let mut acc = Decimal::ZERO;
    for _ in 0..1000 {
        acc += d("199.761080");
    }
    assert_eq!(acc.to_string(), "199761.080000");
}
