import client from './client';

export const bookingApi = {
  create: (data) => client.post('/bookings/bookings', data).then((r) => r.data),

  list: (status, page = 1, limit = 10) => {
    const qs = new URLSearchParams();
    if (status) qs.set('status', status);
    qs.set('page', page);
    qs.set('limit', limit);
    return client.get(`/bookings/bookings?${qs.toString()}`).then((r) => r.data);
  },

  getById: (id) => client.get(`/bookings/bookings/${id}`).then((r) => r.data),

  //TO ye verifyPayment ek http req send kr rha hai in our booking service-->to booking service me ye method services-->paymentClient.js ke andar verifyPayment ka implementation likha hai
  verifyPayment: (id, data) => client.post(`/bookings/bookings/${id}/verify-payment`, data).then((r) => r.data),

  cancel: (id) => client.post(`/bookings/bookings/${id}/cancel`).then((r) => r.data),
};
