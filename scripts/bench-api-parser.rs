#![allow(dead_code)]
mod old {
    include!(env!("PARSER_BASE"));
}
mod new {
    include!(env!("PARSER_NEW"));
}
use std::{hint::black_box, time::Instant};
fn sample(f: impl Fn(), n: usize) -> f64 {
    let t = Instant::now();
    for _ in 0..n {
        f();
    }
    t.elapsed().as_secs_f64() * 1e9 / n as f64
}
fn compare(label: &str, a: impl Fn(), b: impl Fn(), n: usize) {
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for i in 0..11 {
        if i % 2 == 0 {
            x.push(sample(&a, n));
            y.push(sample(&b, n));
        } else {
            y.push(sample(&b, n));
            x.push(sample(&a, n));
        }
    }
    x.sort_by(f64::total_cmp);
    y.sort_by(f64::total_cmp);
    println!(
        "{label}: {:.0} ns -> {:.0} ns (x{:.2})",
        x[5],
        y[5],
        x[5] / y[5]
    );
}
fn check(s: &str) {
    let a = old::strip_api_comments(s).map_err(|e| e.to_string());
    let b = new::strip_api_comments(s)
        .map(|s| s.into_owned())
        .map_err(|e| e.to_string());
    assert_eq!(a, b, "input {s:?}");
}
fn main() {
    let chars = [
        'a', '/', '*', '\n', '\r', '"', '`', '\\', '名', ' ', ':', '0', '😃',
    ];
    let mut seed = 923761u64;
    for n in 0..100000 {
        let mut s = String::new();
        for _ in 0..n % 127 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            s.push(chars[(seed >> 32) as usize % chars.len()]);
        }
        check(&s);
    }
    println!("100000 differential inputs passed");
    let text = include_str!(env!("PARSER_EXAMPLE")).replace("\r\n", "\n");
    let dense = format!("// top\n/* doc */\n{}", text.replace('\n', " // comment\n"));
    let big = format!(
        "type (\n{})\nservice demo {{\n}}\n",
        (0..1000)
            .map(|i| format!("// comment\nData{i} {{\n Id int `json:\"id\"` /* key */\n}}\n"))
            .collect::<String>()
    );
    for (label, s, n) in [
        ("example", text, 3000),
        ("commented", dense, 2500),
        ("large", big, 24),
    ] {
        let s = s.as_str();
        check(s);
        assert_eq!(
            format!("{:?}", old::parse_api(s).unwrap()),
            format!("{:?}", new::parse_api(s).unwrap())
        );
        println!("{label} {} bytes", s.len());
        compare(
            "strip",
            || {
                black_box(old::strip_api_comments(black_box(s)).unwrap());
            },
            || {
                black_box(new::strip_api_comments(black_box(s)).unwrap());
            },
            n * 4,
        );
        compare(
            "parse",
            || {
                black_box(old::parse_api(black_box(s)).unwrap());
            },
            || {
                black_box(new::parse_api(black_box(s)).unwrap());
            },
            n,
        );
    }
}
