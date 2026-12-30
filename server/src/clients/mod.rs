//! Clients for the services this server consults. They block: call them off
//! the Matter thread, and through `blocking::unblock` on a connection's.

pub mod dcl;
mod diagnostic_tlvs;
pub mod meshcop;
pub mod otbr_rest;
