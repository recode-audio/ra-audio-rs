// SPDX-License-Identifier: Apache-2.0
//! Prints the studio check as JSON. Reports only.
fn main() {
    println!("{:#}", ra_rt::report());
}
