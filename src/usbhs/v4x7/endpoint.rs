use core::future::poll_fn;
use core::marker::PhantomData;
use core::task::Poll;

use embassy_usb_driver::{EndpointError, EndpointInfo, Unsupported};

use super::{is_endpoint_stalled, set_endpoint_stalled, slot, Instance, Registers, ACK, NAK, PRESERVE_FLAGS};

pub struct Endpoint<'d, T: Instance, const IN: bool> {
    info: EndpointInfo,
    _lifetime: PhantomData<&'d mut T>,
}

impl<'d, T: Instance, const IN: bool> Endpoint<'d, T, IN> {
    pub(super) fn new(info: EndpointInfo) -> Self {
        Self {
            info,
            _lifetime: PhantomData,
        }
    }
}

impl<T: Instance, const IN: bool> embassy_usb_driver::Endpoint for Endpoint<'_, T, IN> {
    fn info(&self) -> &EndpointInfo {
        &self.info
    }

    async fn wait_enabled(&mut self) {
        let index = slot(self.info.addr.index(), IN);
        poll_fn(|context| {
            T::state().endpoint_wakers[index].register(context.waker());
            T::state().inner.lock(|inner| {
                let inner = inner.borrow();
                if inner.powered && inner.endpoints[index].enabled {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            })
        })
        .await
    }

    fn set_stall(&mut self, stalled: bool) -> Result<(), Unsupported> {
        set_endpoint_stalled::<T>(self.info.addr, stalled);
        Ok(())
    }

    fn is_stalled(&self) -> Result<bool, Unsupported> {
        Ok(is_endpoint_stalled::<T>(self.info.addr))
    }
}

impl<T: Instance> embassy_usb_driver::EndpointOut for Endpoint<'_, T, false> {
    async fn read(&mut self, buffer: &mut [u8]) -> Result<usize, EndpointError> {
        read_packet::<T>(self.info.addr.index(), buffer, None).await
    }
}

impl<T: Instance> embassy_usb_driver::EndpointIn for Endpoint<'_, T, true> {
    async fn write(&mut self, buffer: &[u8]) -> Result<(), EndpointError> {
        if buffer.len() > usize::from(self.info.max_packet_size) {
            return Err(EndpointError::BufferOverflow);
        }
        write_packet::<T>(self.info.addr.index(), buffer, None).await
    }
}

pub(super) async fn read_packet<T: Instance>(
    index: usize,
    buffer: &mut [u8],
    expected_generation: Option<u32>,
) -> Result<usize, EndpointError> {
    let mut generation = expected_generation;
    poll_fn(|context| {
        T::state().endpoint_wakers[slot(index, false)].register(context.waker());
        let ring_slot = T::state().inner.lock(|inner| {
            let mut inner = inner.borrow_mut();
            if !inner.powered {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            let endpoint = &mut inner.endpoints[slot(index, false)];
            let expected = *generation.get_or_insert(endpoint.generation);
            if !endpoint.enabled || endpoint.stalled || expected != endpoint.generation {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            let regs = Registers(T::REGS);
            if index == 0 && regs.control(0, false).read() & 0x88 == 0x88 {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            if endpoint.overflow {
                endpoint.overflow = false;
                return Err(Poll::Ready(Err(EndpointError::BufferOverflow)));
            }
            let config = endpoint.config.unwrap();
            let bulk = index > 0 && config.info.ep_type == embassy_usb_driver::EndpointType::Bulk;
            if bulk && config.queue_packets > 1 {
                if endpoint.rx_queue_count == 0 {
                    regs.control(index, false)
                        .modify(|value| *value = (*value & !0x03) | ACK | PRESERVE_FLAGS);
                    return Err(Poll::Pending);
                }
                let packet = endpoint.rx_queue_read;
                let length = usize::from(endpoint.rx_queue_lengths[usize::from(packet)]);
                return Ok((packet, length, expected, config));
            }
            if !endpoint.rx_ready {
                // Preserve hardware TOG and the write-zero-to-clear status flags.
                // Only RES changes when the consumer re-arms the OUT endpoint.
                regs.control(index, false)
                    .modify(|value| *value = (*value & !0x03) | ACK | PRESERVE_FLAGS);
                return Err(Poll::Pending);
            }
            let length = usize::from(endpoint.rx_length);
            endpoint.rx_ready = false;
            let result = if length > buffer.len() || length > usize::from(config.buffer.size) {
                Err(EndpointError::BufferOverflow)
            } else {
                unsafe { config.buffer.read(&mut buffer[..length]) };
                Ok(length)
            };
            // Bulk OUT stays at NAK until the consumer asks for another packet.
            if !bulk {
                regs.control(index, false).modify(|value| {
                    *value = (*value & 0x0c) | if index == 0 { NAK } else { ACK } | PRESERVE_FLAGS;
                });
            }
            Err(Poll::Ready(result))
        });

        let (packet, length, expected, config) = match ring_slot {
            Ok(ring_slot) => ring_slot,
            Err(poll) => return poll,
        };

        // Copy outside the critical section so USBHS interrupts can rotate DMA
        // slots without waiting on a 512-byte memory copy. `rx_queue_count` has
        // not been decremented yet, so the ISR cannot reuse `packet`.
        let result = if length > buffer.len() || length > usize::from(config.buffer.size) {
            Err(EndpointError::BufferOverflow)
        } else {
            unsafe { config.packet_buffer(packet).read(&mut buffer[..length]) };
            Ok(length)
        };

        T::state().inner.lock(|inner| {
            let mut inner = inner.borrow_mut();
            if !inner.powered {
                return Poll::Ready(Err(EndpointError::Disabled));
            }
            let endpoint = &mut inner.endpoints[slot(index, false)];
            if !endpoint.enabled || endpoint.stalled || expected != endpoint.generation {
                return Poll::Ready(Err(EndpointError::Disabled));
            }
            let regs = Registers(T::REGS);
            endpoint.rx_queue_read = (packet + 1) % config.queue_packets;
            let was_full = endpoint.rx_queue_count == config.queue_packets;
            endpoint.rx_queue_count -= 1;
            if was_full {
                regs.dma(index, false)
                    .write_value(config.packet_buffer(endpoint.rx_queue_write).address as u32);
                regs.control(index, false)
                    .modify(|value| *value = (*value & !0x03) | ACK | PRESERVE_FLAGS);
            }
            Poll::Ready(result)
        })
    })
    .await
}

pub(super) async fn write_packet<T: Instance>(
    index: usize,
    buffer: &[u8],
    expected_generation: Option<u32>,
) -> Result<(), EndpointError> {
    let mut generation = expected_generation;
    let mut submitted = false;
    poll_fn(|context| {
        T::state().endpoint_wakers[slot(index, true)].register(context.waker());
        let ring_slot = T::state().inner.lock(|inner| {
            let mut inner = inner.borrow_mut();
            if !inner.powered {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            let endpoint = &mut inner.endpoints[slot(index, true)];
            let expected = *generation.get_or_insert(endpoint.generation);
            if !endpoint.enabled || endpoint.stalled || expected != endpoint.generation {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            let regs = Registers(T::REGS);
            if index == 0 && regs.control(0, false).read() & 0x88 == 0x88 {
                return Err(Poll::Ready(Err(EndpointError::Disabled)));
            }
            if endpoint.overflow {
                endpoint.overflow = false;
                return Err(Poll::Ready(Err(EndpointError::BufferOverflow)));
            }
            let config = endpoint.config.unwrap();
            let bulk = index > 0 && config.info.ep_type == embassy_usb_driver::EndpointType::Bulk;
            if bulk && config.queue_packets > 1 {
                if buffer.len() > usize::from(config.info.max_packet_size) {
                    return Err(Poll::Ready(Err(EndpointError::BufferOverflow)));
                }
                if endpoint.tx_queue_count == config.queue_packets {
                    return Err(Poll::Pending);
                }
                return Ok((endpoint.tx_queue_write, expected, config));
            }
            if !submitted {
                if endpoint.tx_busy {
                    return Err(Poll::Pending);
                }
                if buffer.len() > usize::from(config.info.max_packet_size) {
                    return Err(Poll::Ready(Err(EndpointError::BufferOverflow)));
                }
                unsafe { config.buffer.write(buffer) };
                endpoint.tx_done = false;
                endpoint.tx_busy = true;
                regs.tx_length(index).write_value(buffer.len() as u16);
                regs.control(index, true)
                    .modify(|value| *value = (*value & 0x0c) | ACK | PRESERVE_FLAGS);
                submitted = true;
            }
            if endpoint.tx_done {
                endpoint.tx_done = false;
                Err(Poll::Ready(Ok(())))
            } else {
                Err(Poll::Pending)
            }
        });

        let (packet, expected, config) = match ring_slot {
            Ok(ring_slot) => ring_slot,
            Err(poll) => return poll,
        };

        // Copy outside the critical section; the ISR only touches `tx_queue_read`
        // and `tx_queue_count`, so `packet` is invisible to hardware until below.
        unsafe { config.packet_buffer(packet).write(buffer) };

        T::state().inner.lock(|inner| {
            let mut inner = inner.borrow_mut();
            if !inner.powered {
                return Poll::Ready(Err(EndpointError::Disabled));
            }
            let endpoint = &mut inner.endpoints[slot(index, true)];
            if !endpoint.enabled || endpoint.stalled || expected != endpoint.generation {
                return Poll::Ready(Err(EndpointError::Disabled));
            }
            let regs = Registers(T::REGS);
            endpoint.tx_queue_lengths[usize::from(packet)] = buffer.len() as u16;
            endpoint.tx_queue_write = (packet + 1) % config.queue_packets;
            endpoint.tx_queue_count += 1;
            if endpoint.tx_queue_count == 1 {
                regs.dma(index, true)
                    .write_value(config.packet_buffer(packet).address as u32);
                regs.tx_length(index).write_value(buffer.len() as u16);
                regs.control(index, true)
                    .modify(|value| *value = (*value & 0x0c) | ACK | PRESERVE_FLAGS);
            }
            Poll::Ready(Ok(()))
        })
    })
    .await
}
