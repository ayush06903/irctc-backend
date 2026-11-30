import { useState } from 'react';
import { useNavigate } from 'react-router-dom';
import { useAuthStore } from '../../store/auth.store';
import { useBookingStore } from '../../store/booking.store';
import { bookingApi } from '../../api/booking.api';
import { loadRazorpayScript, openRazorpayCheckout } from '../../utils/razorpay';
import { useToast } from '../ui/Toast';
import Button from '../ui/Button';

export default function PaymentButton({ passengers, scheduleId, seatIds, disabled }) {
  const [loading, setLoading] = useState(false);
  const user = useAuthStore((s) => s.user);
  const reset = useBookingStore((s) => s.reset);
  const fromStation = useBookingStore((s) => s.fromStation);  // --- SEGMENT BOOKING
  const toStation = useBookingStore((s) => s.toStation);      // --- SEGMENT BOOKING
  const navigate = useNavigate();
  const showToast = useToast();

  //neeche Confirm and pay wale button me click krte hi ye handleclick call hoga
  const handlePay = async () => { 
    setLoading(true);
    try {
      const idempotencyKey = crypto.randomUUID();
      // --- SEGMENT BOOKING: Include fromStation/toStation segment params ---
      const res = await bookingApi.create({
        scheduleId, seatIds, passengers, idempotencyKey,
        fromStationId: fromStation?.stationId,
        toStationId: toStation?.stationId,
        fromSeq: fromStation?.sequenceNumber,
        toSeq: toStation?.sequenceNumber,
      });
      const booking = res.data || res;
      const paymentOrder = booking.paymentOrder;

      //agar res me paymentOrder ya gaewayOrderId hai iska mtlb hai payment order create hogya hai
      if (!paymentOrder?.gatewayOrderId) {
        showToast('Booking created but payment order missing', 'warning');
        navigate(`/bookings/${booking.bookingId}`);
        return;
      }

      //razor pay sdk load hoga nad phir razorpay modale open hoga
      await loadRazorpayScript();

      openRazorpayCheckout({
        keyId: paymentOrder.keyId,
        orderId: paymentOrder.gatewayOrderId,
        amount: paymentOrder.amount,
        currency: paymentOrder.currency || 'INR',
        bookingDescription: `Booking ${booking.bookingId}`,
        user,
        //ye onSuccess hai FRONEND CALLBACK
        onSuccess: async (response) => {
          try {
                         //jaisa hmne phle bhi dekha ki frontend backend pr req bhejta hai fo verification of weather the payment ka status was success or not
                         //yha hmne backend ka method call kra ---> ye method backend pr payment verify kregi aur payment ko capture kregi(jiske andar hmm razorpay signature match krenge)
            await bookingApi.verifyPayment(booking.bookingId, {
                            //ye bookingApi ke andar ka verifyPayment hmne call kara ye ek http req bhejta hai booking service ko and then booking service phr se ek http call kri hai to payment service aur ye http req call krti hai payment services ke payment.controller.js ke andar ke verifyAndCapture method ko call krti hai
                            //so finally payment ko verify hmare payment.controller.js ke verifyAndCapture.js krta hai
              razorpayPaymentId: response.razorpay_payment_id,
              razorpaySignature: response.razorpay_signature,
            });
            showToast('Payment verified! Confirming booking...', 'success');
          } catch (err) {
            showToast('Payment received. Confirmation may take a moment.', 'warning');
          }
          reset();
          navigate(`/bookings/${booking.bookingId}`);
        },
        onDismiss: () => {
          showToast('Payment cancelled. Your seats are held temporarily.', 'warning');
          reset();
          navigate(`/bookings/${booking.bookingId}`);
        },
        onFailure: (response) => {
          showToast('Payment failed: ' + (response?.error?.description || 'Unknown error'), 'error');
          reset();
          navigate(`/bookings/${booking.bookingId}`);
        },
      });
    } catch (err) {
      const msg = err.response?.data?.message || err.message || 'Booking failed';
      showToast(msg, 'error');
    } finally {
      setLoading(false);
    }
  };

  return (
    <Button onClick={handlePay} loading={loading} disabled={disabled} className="w-full text-base py-3">
      Confirm & Pay
    </Button>
    //jaise hi user is Confirm and Pay button pr click krega vaise hi booking feature chalyu hoga
  );
}
