//go to 15 hour 34 min to see brief flow of payment service
let scriptLoaded = false;

export function loadRazorpayScript() {
  if (scriptLoaded && window.Razorpay) return Promise.resolve();

  return new Promise((resolve, reject) => {
    if (document.querySelector('script[src*="razorpay"]')) {
      scriptLoaded = true;
      resolve();
      return;
    }
    const script = document.createElement('script');
    script.src = 'https://checkout.razorpay.com/v1/checkout.js';
    script.onload = () => {
      scriptLoaded = true;
      resolve();
    };
    script.onerror = () => reject(new Error('Failed to load Razorpay SDK'));
    document.body.appendChild(script);
  });
}
              //is function ko hmm frontend(frontend/src/component/booking/paymentButton.jsx) se call krte hain when we click on confirm and pay button 
export function openRazorpayCheckout({ keyId, orderId, amount, currency, bookingDescription, user, onSuccess, onDismiss, onFailure }) {
  //jo bhi data hme frontend se mila hai usko hmm option variable me object ke form me store kr rhe hain
  const options = {
    key: keyId,
    amount,
    currency: currency || 'INR',
    order_id: orderId,
    name: 'IRCTC Booking',
    description: bookingDescription || 'Train Ticket Booking',
    prefill: {
      name: user ? `${user.firstName || ''} ${user.lastName || ''}`.trim() : '',
      email: user?.email || '',
    },
    theme: { color: '#1a237e' },
                //agar card details sahi hai to handler onSuccess method call krega--->YHI HAI FRONTEND CALLBACK(JISE HMM CLIENT SIDE VERIFICATION BOL RHE THE)
    handler: (response) => onSuccess(response), 
    modal: { ondismiss: onDismiss },
  };

  const rzp = new window.Razorpay(options);
  rzp.on('payment.failed', onFailure);
  rzp.open();            //yha pr hmne razorpay modale open krdia hai
          //ab ye modale open hone ke baad user payment method select krega(credit/debit) and then user will click on pay button
          //aur ab user jaise hi pay pr click krega to user ki saari card deail jayegi razorpay ke paas
          //razorpayy paymment ko krega process
          //agar card details sahi hui to payment ko krdega success 
          //aur agar card details galat hui to payment krdega fail
  return rzp;
}
